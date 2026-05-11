#!/usr/bin/env bash
# WSL bootstrap script to install Java, Hadoop, Spark, Python deps and initialize Airflow.
# Run inside Ubuntu WSL as a normal user.

set -euo pipefail

echo "Updating apt packages..."
sudo apt update && sudo apt upgrade -y

echo "Installing system packages..."
sudo apt install -y openjdk-11-jdk python3 python3-venv python3-pip curl unzip net-tools wget

TOOLS_DIR="$HOME/tools"
mkdir -p "$TOOLS_DIR"
cd "$TOOLS_DIR"

if [ ! -d "$TOOLS_DIR/hadoop-3.3.6" ]; then
  echo "Downloading Hadoop 3.3.6..."
  wget -q https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
  tar -xzf hadoop-3.3.6.tar.gz
fi

if [ ! -d "$TOOLS_DIR/spark-3.4.1-bin-hadoop3" ]; then
  echo "Downloading Spark 3.4.1..."
  wget -q https://downloads.apache.org/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz
  tar -xzf spark-3.4.1-bin-hadoop3.tgz
fi

cat >> ~/.bashrc <<'BASH'
export HADOOP_HOME="$HOME/tools/hadoop-3.3.6"
export SPARK_HOME="$HOME/tools/spark-3.4.1-bin-hadoop3"
export PATH="$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin"
BASH

source ~/.bashrc || true

echo "Creating HDFS runtime directories..."
mkdir -p /tmp/hadoop-${USER}/namenode
mkdir -p /tmp/hadoop-${USER}/datanode

echo "Starting HDFS and YARN (single-node)..."
# start-dfs and start-yarn may require additional config; attempt and ignore failures
set +e
$HADOOP_HOME/sbin/start-dfs.sh || true
$HADOOP_HOME/sbin/start-yarn.sh || true
set -e

echo "WSL bootstrap complete."
echo "Open a new shell or run 'source ~/.bashrc' to pick up HADOOP_HOME and SPARK_HOME."

echo "To finish inside project directory (Windows path mounted under /mnt), run:"
echo "  cd /mnt/d/AIvolution/Big\\ Data/retail-sales-pipeline"
echo "  python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt"
echo "  export AIRFLOW_HOME=~/airflow; export AIRFLOW__CORE__EXECUTOR=LocalExecutor; airflow db init"
echo "  airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin"
echo "  python /mnt/d/AIvolution/Big\\ Data/retail-sales-pipeline/airflow/setup_airflow_windows.py --apply"
