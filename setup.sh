#!/usr/bin/env bash
# Retail Sales Pipeline - Quick Start Script (Linux)
set -euo pipefail

GREEN='\033[0;32m'
YELLOW='\033[0;33m'
CYAN='\033[0;36m'
RED='\033[0;31m'
GRAY='\033[0;90m'
WHITE='\033[0;37m'
NC='\033[0m'

echo -e "${GREEN}=== Retail Sales Pipeline Setup ===${NC}"

# 1. Check Python
echo -e "\n${YELLOW}[1/5] Checking Python...${NC}"
if ! python3 --version 2>/dev/null; then
    echo -e "${RED}ERROR: Python 3 not found. Please install Python 3.8+${NC}"
    exit 1
fi

# 2. Install dependencies
echo -e "\n${YELLOW}[2/5] Installing Python dependencies...${NC}"
uv pip install -r requirements.txt

# 3. Copy .env file
echo -e "\n${YELLOW}[3/5] Setting up environment file...${NC}"
if [ ! -f ".env" ]; then
    cp .env.example .env
    echo -e "${YELLOW}Created .env file - PLEASE EDIT WITH YOUR CREDENTIALS${NC}"
else
    echo -e "${GREEN}.env file already exists${NC}"
fi

# 4. Create directories
echo -e "\n${YELLOW}[4/5] Creating HDFS directories (requires Hadoop running)...${NC}"
echo -e "${CYAN}Note: Make sure Hadoop is installed and running first${NC}"
echo -e "${GRAY}  hdfs namenode -format  (first time only)${NC}"
echo -e "${GRAY}  \$HADOOP_HOME/sbin/start-dfs.sh${NC}"
echo -e "${GRAY}  \$HADOOP_HOME/sbin/start-yarn.sh${NC}"
echo -e "${GRAY}  hdfs dfs -mkdir -p /retail/raw /retail/staging /retail/processed${NC}"

# 5. Initialize Airflow
echo -e "\n${YELLOW}[5/5] Initializing Airflow...${NC}"
echo -e "${CYAN}Run these commands manually:${NC}"
echo -e "${GRAY}  airflow db init${NC}"
echo -e "${GRAY}  airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com${NC}"

echo -e "\n${GREEN}=== Setup Complete! ===${NC}"
echo -e "\n${YELLOW}Next Steps:${NC}"
echo -e "${WHITE}1. Edit .env file with your Snowflake credentials${NC}"
echo -e "${WHITE}2. Start Hadoop and YARN${NC}"
echo -e "${WHITE}3. Upload your CSV data to HDFS: hdfs dfs -put /path/to/data.csv /retail/raw/${NC}"
echo -e "${WHITE}4. Initialize and start Airflow${NC}"
echo -e "${WHITE}5. Trigger the DAG in Airflow UI (http://localhost:8080)${NC}"

echo -e "\n${CYAN}For detailed instructions, see implementation.md and README.md${NC}"
