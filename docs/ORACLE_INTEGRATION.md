# Oracle integration pattern (untested against Oracle)
`src/fadp/oracle_extract.py` implements watermark-based incremental extraction through Spark JDBC:
identifier allow-listing, validated timestamp watermark, ORDER BY for stable paging, exact-decimal type mapping,
and a watermark that never regresses. Credentials come from `ORACLE_JDBC_URL`, `ORACLE_USER`, `ORACLE_PASSWORD`.
The extracted DataFrame would be written to the bronze landing path as a new batch. No Oracle database was used.
