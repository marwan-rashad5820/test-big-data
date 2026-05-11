Airflow on Windows — Quick Setup
--------------------------------

1. Create and activate a Python virtualenv (use PowerShell):

```
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
```

2. Set `AIRFLOW_HOME` and use `LocalExecutor` (PowerShell):

```
setx AIRFLOW_HOME "C:\airflow"
setx AIRFLOW__CORE__EXECUTOR "LocalExecutor"
```

Restart your shell so the environment variables are visible.

3. Initialise Airflow DB and create a default user:

```
airflow db init
airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

4. Bootstrap connections and variables (dry-run first):

```
python airflow\setup_airflow_windows.py
python airflow\setup_airflow_windows.py --apply
```

5. Start the scheduler and webserver in two separate terminals:

```
airflow scheduler
airflow webserver --port 8080
```

6. Run the pipeline DAG:

- Open Airflow UI at `http://localhost:8080` and turn on the `retail_sales_pipeline` DAG.
- Trigger a DAG run and watch logs.

Notes:
- If you want to run the lightweight local pipeline (no HDFS/YARN), use the `retail_sales_local.py` DAG.
- Make sure `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` and `JAVA_HOME` are set in your `.env` if using Spark locally.
