test:
	python -m pytest -q
run:
	PYTHONPATH=src python -m fadp.generate && PYTHONPATH=src python -m fadp.pipeline && PYTHONPATH=src python -m fadp.dashboard
