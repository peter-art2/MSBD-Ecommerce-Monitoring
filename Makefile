.PHONY: up consumer producer dashboard scheduler reconcile backup benchmark test

up:
	docker compose up -d

consumer:
	python -m src.kafka_consumer

producer:
	python -m src.kafka_producer --speed 3600 --limit 500 --start-date 2018-01-01

dashboard:
	streamlit run dashboard/app.py

scheduler:
	python -m src.scheduler --interval 60

reconcile:
	python -m src.reconcile_audit

backup:
	python -m scripts.backup_zip

patch-stats:
	python -m scripts.patch_products_stats

benchmark:
	python -m scripts.benchmark_eval

test:
	pytest -v
