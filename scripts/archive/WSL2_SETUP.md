WSL2 Setup — Run the pipeline with full Hadoop/YARN + Airflow
-------------------------------------------------------------

This project is easiest to run with WSL2 (Ubuntu) on Windows when you need Hadoop, YARN, and native Spark. The steps below bootstrap a development environment inside WSL2 and make the repository available at `/mnt/d/AIvolution/Big Data/retail-sales-pipeline`.

Prerequisites on Windows:
- WSL2 enabled and a Linux distribution installed (Ubuntu 22.04 recommended).
- Windows file sharing: keep repo on the Windows drive (D:) accessible from WSL via `/mnt/d/...`.
- Optional: increase WSL memory/cpu in `.wslconfig` for Spark.

Quick steps (run in Windows PowerShell):

1) Open WSL shell (Ubuntu) and update packages:

```bash
# in Ubuntu / WSL2 shell
sudo apt update && sudo apt upgrade -y
```

2) Install system dependencies (Java, Python, pip, curl):

```bash
sudo apt install -y openjdk-11-jdk python3 python3-venv python3-pip curl unzip net-tools
```

3) Install Hadoop and Spark (simple developer install):

```bash
# create a tools folder
mkdir -p ~/tools && cd ~/tools
# Hadoop (tested with 3.x)
wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
export HADOOP_HOME=~/tools/hadoop-3.3.6

# Spark (tested with 3.4.x)
wget https://downloads.apache.org/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz
tar -xzf spark-3.4.1-bin-hadoop3.tgz
export SPARK_HOME=~/tools/spark-3.4.1-bin-hadoop3

# Add to .bashrc (append)
echo "export HADOOP_HOME=\$HOME/tools/hadoop-3.3.6" >> ~/.bashrc
echo "export SPARK_HOME=\$HOME/tools/spark-3.4.1-bin-hadoop3" >> ~/.bashrc
echo 'export PATH="$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin"' >> ~/.bashrc
source ~/.bashrc
```

4) Configure minimal Hadoop single-node (developer) settings:

```bash
# Edit HADOOP_HOME/etc/hadoop/core-site.xml and hdfs-site.xml to set namenode directories.
# The project already expects HDFS_NAMENODE=hdfs://localhost:9000; create the directories:
mkdir -p /tmp/hadoop-${USER}/namenode
mkdir -p /tmp/hadoop-${USER}/datanode

# Start HDFS and YARN
$HADOOP_HOME/sbin/start-dfs.sh
$HADOOP_HOME/sbin/start-yarn.sh
```

5) Mount and use the Windows repo path: in WSL the repo is at `/mnt/d/AIvolution/Big Data/retail-sales-pipeline` if cloned on D:\

6) Create Python venv and install Python deps inside WSL:

```bash
cd /mnt/d/AIvolution/Big\ Data/retail-sales-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

7) Initialize Airflow in WSL and add connections (use the project's helper):

```bash
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
airflow db init
airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin
python /mnt/d/AIvolution/Big\ Data/retail-sales-pipeline/airflow/setup_airflow_windows.py --apply
```

8) Start Airflow scheduler and webserver inside WSL (two shells):

```bash
airflow scheduler
airflow webserver --port 8080
```

9) Use Airflow UI at `http://localhost:8080` (accessible from Windows) and enable the `retail_sales_pipeline` DAG. Use `retail_sales_local` DAG for a pure local Spark run.

Troubleshooting
- If ports or services fail, check logs under `$AIRFLOW_HOME/logs` and YARN/HDFS logs under `$HADOOP_HOME/logs`.
- If you prefer containerized Airflow instead, I can add a `docker-compose` based setup instead of full native Hadoop.

Next steps I will do for you (if you'd like):
- Add a WSL bootstrap script to automate these steps inside WSL (`airflow/wsl_setup.sh`).
- Modify DAGs further to support toggle between HDFS vs local filesystem.
- Test a full end-to-end run in WSL (I can run compatibility checks and patch code here).
