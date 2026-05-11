.PHONY: up down logs rebuild restart ps init clean

# Build and start all services
up:
	docker compose up --build -d

# Build fresh (no cache)
rebuild:
	docker compose build --no-cache
	docker compose up -d

# Stop all
down:
	docker compose down

# Stop and remove volumes (clean slate)
clean:
	docker compose down -v

# View logs (all services)
logs:
	docker compose logs -f

# View logs for specific services
logs-airflow:
	docker compose logs -f airflow-api-server airflow-scheduler

# Restart Airflow services
restart:
	docker compose restart airflow-api-server airflow-scheduler

# List running services
ps:
	docker compose ps

# Show Airflow UI URL
ui:
	@echo "Airflow UI: http://localhost:8081 (admin/admin)"

# Trigger DAG manually
trigger:
	docker compose exec airflow-api-server airflow dags trigger retail_sales_pipeline

# Run full pipeline standalone
pipeline:
	docker compose exec airflow-api-server bash -c "cd /opt/airflow/project && python run_full_pipeline.py"

# Test Snowflake connection
test-sf:
	docker compose exec airflow-api-server python -c "import snowflake.connector; print('snowflake-connector-python OK')"
