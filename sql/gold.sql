-- Gold layer: Spark SQL. Placeholders {silver}, {gold}, {ops}, {quarantine} are replaced with schema names.
-- Statements are separated by a line containing only "--;". Figures are derived from silver; nothing here
-- changes source records. "Indicators" are review prompts, never conclusions of wrongdoing.

--name: expenditure_by_vendor_month
CREATE OR REPLACE TABLE {gold}.expenditure_by_vendor_month USING DELTA AS
SELECT date_trunc('month', i.invoice_date)  AS month,
       i.vendor_id, v.vendor_name,
       COUNT(*)                              AS invoice_count,
       CAST(SUM(i.amount) AS DECIMAL(18,2))  AS invoiced_total
FROM {silver}.invoices i
LEFT JOIN {silver}.vendors v ON v.vendor_id = i.vendor_id
GROUP BY date_trunc('month', i.invoice_date), i.vendor_id, v.vendor_name
--;

--name: budget_vs_actual
CREATE OR REPLACE TABLE {gold}.budget_vs_actual USING DELTA AS
WITH actual AS (
  SELECT cost_center, year(txn_date) AS fiscal_year, month(txn_date) AS month,
         CAST(SUM(amount) AS DECIMAL(18,2)) AS actual_amount
  FROM {silver}.transactions GROUP BY cost_center, year(txn_date), month(txn_date))
SELECT b.fiscal_year, b.cost_center, b.month, b.budget_amount,
       COALESCE(a.actual_amount, CAST(0 AS DECIMAL(18,2))) AS actual_amount,
       CAST(COALESCE(a.actual_amount, 0) - b.budget_amount AS DECIMAL(18,2)) AS variance,
       ROUND(100 * (COALESCE(a.actual_amount, 0) - b.budget_amount) / b.budget_amount, 1) AS variance_pct,
       CASE WHEN COALESCE(a.actual_amount, 0) > b.budget_amount THEN 'OVER_BUDGET' ELSE 'WITHIN_BUDGET' END AS status
FROM {silver}.budgets b
LEFT JOIN actual a ON a.cost_center = b.cost_center AND a.fiscal_year = b.fiscal_year AND a.month = b.month
--;

--name: duplicate_payment_indicators
CREATE OR REPLACE TABLE {gold}.duplicate_payment_indicators USING DELTA AS
SELECT 'MULTIPLE_PAYMENTS_EXCEED_INVOICE' AS indicator_type, invoice_id AS reference_id, vendor_id,
       CAST(paid_amount - invoice_amount AS DECIMAL(18,2)) AS amount_at_risk,
       CONCAT(payment_count, ' payments totalling ', paid_amount, ' against an invoice of ', invoice_amount) AS detail
FROM {silver}.invoice_recon
WHERE payment_count > 1 AND recon_status = 'OVERPAID'
UNION ALL
SELECT 'SAME_VENDOR_NUMBER_AMOUNT', CONCAT_WS(',', COLLECT_LIST(invoice_id)), vendor_id,
       CAST(MIN(invoice_amount) AS DECIMAL(18,2)),
       CONCAT(COUNT(*), ' invoices share vendor, invoice number and amount')
FROM {silver}.invoice_recon
GROUP BY vendor_id, invoice_number, invoice_amount
HAVING COUNT(*) > 1
--;

--name: outstanding_balances
CREATE OR REPLACE TABLE {gold}.outstanding_balances USING DELTA AS
WITH asof AS (SELECT MAX(invoice_date) AS as_of FROM {silver}.invoices)
SELECT r.invoice_id, r.vendor_id, v.vendor_name, r.invoice_date, r.due_date, r.invoice_amount, r.paid_amount, r.balance,
       a.as_of, DATEDIFF(a.as_of, r.due_date) AS days_past_due,
       CASE WHEN DATEDIFF(a.as_of, r.due_date) <= 0  THEN 'CURRENT'
            WHEN DATEDIFF(a.as_of, r.due_date) <= 30 THEN '1-30'
            WHEN DATEDIFF(a.as_of, r.due_date) <= 60 THEN '31-60'
            ELSE '60+' END AS aging_bucket
FROM {silver}.invoice_recon r CROSS JOIN asof a
LEFT JOIN {silver}.vendors v ON v.vendor_id = r.vendor_id
WHERE r.balance > 0.01 AND r.status <> 'DISPUTED'
--;

--name: reconciliation_exceptions
CREATE OR REPLACE TABLE {gold}.reconciliation_exceptions USING DELTA AS
SELECT 'OVERPAID_INVOICE' AS exception_type, invoice_id AS reference_id, vendor_id, CAST(-balance AS DECIMAL(18,2)) AS amount,
       'Payments exceed invoice amount' AS detail
FROM {silver}.invoice_recon WHERE recon_status = 'OVERPAID'
UNION ALL
SELECT 'INVOICE_EXCEEDS_PO', invoice_id, vendor_id, CAST(invoice_amount - po_amount AS DECIMAL(18,2)),
       'Single invoice larger than its purchase order (beyond tolerance)'
FROM {silver}.invoice_recon WHERE over_po_invoice
UNION ALL
SELECT 'PO_CUMULATIVE_OVERBILLED', po_id, MAX(vendor_id), CAST(MAX(po_invoiced_total) - MAX(po_amount) AS DECIMAL(18,2)),
       'Invoices on this PO total more than the PO (beyond tolerance)'
FROM {silver}.invoice_recon WHERE over_po_cumulative GROUP BY po_id
UNION ALL
SELECT 'ORPHAN_PAYMENT', payment_id, CAST(NULL AS STRING), CAST(amount AS DECIMAL(18,2)),
       'Payment references an invoice that does not exist in silver (quarantined)'
FROM {quarantine}.payments WHERE array_contains(_dq_errors, 'ORPHAN_INVOICE')
--;

--name: vendor_analytics
CREATE OR REPLACE TABLE {gold}.vendor_analytics USING DELTA AS
WITH x AS (SELECT vendor_id, COUNT(*) AS exception_count FROM {gold}.reconciliation_exceptions
           WHERE vendor_id IS NOT NULL GROUP BY vendor_id),
     t AS (SELECT SUM(invoice_amount) AS grand_total FROM {silver}.invoice_recon)
SELECT v.vendor_id, v.vendor_name, v.country,
       COUNT(r.invoice_id) AS invoice_count,
       CAST(COALESCE(SUM(r.invoice_amount), 0) AS DECIMAL(18,2)) AS invoiced_total,
       CAST(COALESCE(SUM(r.paid_amount), 0) AS DECIMAL(18,2))    AS paid_total,
       CAST(COALESCE(SUM(GREATEST(r.balance, 0)), 0) AS DECIMAL(18,2)) AS outstanding,
       ROUND(AVG(DATEDIFF(r.last_payment_date, r.invoice_date)), 1) AS avg_days_to_pay,
       COALESCE(MAX(x.exception_count), 0) AS exception_count,
       ROUND(100 * COALESCE(SUM(r.invoice_amount), 0) / MAX(t.grand_total), 2) AS share_of_spend_pct
FROM {silver}.vendors v
LEFT JOIN {silver}.invoice_recon r ON r.vendor_id = v.vendor_id
LEFT JOIN x ON x.vendor_id = v.vendor_id
CROSS JOIN t
GROUP BY v.vendor_id, v.vendor_name, v.country
--;

--name: monthly_trends
CREATE OR REPLACE TABLE {gold}.monthly_trends USING DELTA AS
WITH inv AS (SELECT date_trunc('month', invoice_date) AS month, COUNT(*) AS invoice_count,
                    CAST(SUM(amount) AS DECIMAL(18,2)) AS invoiced_total FROM {silver}.invoices GROUP BY 1),
     pay AS (SELECT date_trunc('month', payment_date) AS month, CAST(SUM(amount) AS DECIMAL(18,2)) AS paid_total
             FROM {silver}.payments GROUP BY 1)
SELECT COALESCE(inv.month, pay.month) AS month, COALESCE(inv.invoice_count, 0) AS invoice_count,
       COALESCE(inv.invoiced_total, CAST(0 AS DECIMAL(18,2))) AS invoiced_total,
       COALESCE(pay.paid_total, CAST(0 AS DECIMAL(18,2))) AS paid_total,
       ROUND(100 * (inv.invoiced_total - LAG(inv.invoiced_total) OVER (ORDER BY COALESCE(inv.month, pay.month)))
             / LAG(inv.invoiced_total) OVER (ORDER BY COALESCE(inv.month, pay.month)), 1) AS invoiced_mom_pct
FROM inv FULL OUTER JOIN pay ON inv.month = pay.month
--;

--name: data_quality_metrics
CREATE OR REPLACE TABLE {gold}.data_quality_metrics USING DELTA AS
SELECT entity, batch_id, rows_in, duplicates_removed, rows_valid, rows_quarantined,
       ROUND(100 * quarantine_rate, 2) AS quarantine_pct, error_counts, status, logged_at
FROM {ops}.dq_report
--;

--name: executive_summary
CREATE OR REPLACE TABLE {gold}.executive_summary USING DELTA AS
SELECT (SELECT MAX(invoice_date) FROM {silver}.invoices)                              AS as_of,
       (SELECT COUNT(*) FROM {silver}.invoices)                                       AS invoices,
       (SELECT CAST(SUM(amount) AS DECIMAL(18,2)) FROM {silver}.invoices)             AS total_invoiced,
       (SELECT CAST(SUM(amount) AS DECIMAL(18,2)) FROM {silver}.payments)             AS total_paid,
       (SELECT CAST(SUM(balance) AS DECIMAL(18,2)) FROM {gold}.outstanding_balances)  AS outstanding,
       (SELECT COUNT(*) FROM {gold}.reconciliation_exceptions)                        AS reconciliation_exceptions,
       (SELECT COUNT(*) FROM {gold}.duplicate_payment_indicators)                     AS duplicate_indicators_for_review,
       (SELECT SUM(rows_quarantined) FROM {ops}.dq_report)                            AS quarantined_rows,
       (SELECT SUM(rows_in) FROM {ops}.dq_report)                                     AS rows_received,
       (SELECT COUNT(*) FROM {gold}.budget_vs_actual WHERE status = 'OVER_BUDGET')    AS over_budget_cost_center_months
--;
