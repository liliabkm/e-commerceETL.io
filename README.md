# ─────────────────────────────────────────────────────────────
#  E-Commerce Data Platform — Makefile
#  All the commands you need to run the project.
#  Usage: make <target>
# ─────────────────────────────────────────────────────────────

.PHONY: help up down logs status produce-orders dbt-run dbt-test dbt-docs

# Default target: show help
help:
	@echo ""
	@echo "  E-Commerce Data Platform"
	@echo "  ─────────────────────────────────────────────"
	@echo "  make up              Start all services (Kafka, Airflow, MinIO)"
	@echo "  make down            Stop and remove containers + volumes"
	@echo "  make logs            Follow logs for all services"
	@echo "  make status          Show running containers"
	@echo ""
	@echo "  make produce-orders  Start Kafka order events producer"
	@echo "  make produce-burst   Send 500 test events instantly"
	@echo ""
	@echo "  make dbt-run         Run all dbt models"
	@echo "  make dbt-test        Run all dbt tests"
	@echo "  make dbt-docs        Build and serve dbt documentation"
	@echo ""
	@echo "  Interfaces:"
	@echo "  - Airflow UI  : http://localhost:8080  (admin/admin)"
	@echo "  - Kafka UI    : http://localhost:8090"
	@echo "  - MinIO UI    : http://localhost:9001  (minioadmin/minioadmin)"
	@echo ""

# ── Infrastructure ────────────────────────────────────────────

up:
	@echo " Starting all services..."
	docker-compose up -d
	@echo ""
	@echo " Waiting for services to be ready..."
	@sleep 10
	@echo ""
	@echo " Services running:"
	@echo "   Airflow  → http://localhost:8080  (admin / admin)"
	@echo "   Kafka UI → http://localhost:8090"
	@echo "   MinIO    → http://localhost:9001  (minioadmin / minioadmin)"

down:
	@echo " Stopping all services..."
	docker-compose down -v

logs:
	docker-compose logs -f

status:
	docker-compose ps

# ── Kafka ─────────────────────────────────────────────────────

produce-orders:
	@echo " Starting order events producer (Ctrl+C to stop)..."
	cd ingestion/kafka/producers && python orders_producer.py --interval 1.0

produce-burst:
	@echo " Sending 500 test events..."
	cd ingestion/kafka/producers && python orders_producer.py --burst --count 500

# ── dbt ───────────────────────────────────────────────────────

dbt-run:
	cd dbt_project && dbt run

dbt-test:
	cd dbt_project && dbt test

dbt-docs:
	cd dbt_project && dbt docs generate && dbt docs serve

# ── Setup ─────────────────────────────────────────────────────

install-deps:
	pip install \
		kafka-python \
		faker \
		boto3 \
		pandas \
		pyarrow \
		apache-airflow==2.8.1 \
		dbt-snowflake==1.7.0 \
		great-expectations==0.18.0 \
		pyspark==3.5.0

setup: install-deps up
	@echo " Environment ready!"