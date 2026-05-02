# Retail Sales Pipeline - Quick Start Script
# Run this in PowerShell to get started quickly

Write-Host "=== Retail Sales Pipeline Setup ===" -ForegroundColor Green

# 1. Check Python
Write-Host "`n[1/5] Checking Python..." -ForegroundColor Yellow
python --version
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Python not found. Please install Python 3.8+" -ForegroundColor Red
    exit 1
}

# 2. Install dependencies
Write-Host "`n[2/5] Installing Python dependencies..." -ForegroundColor Yellow
pip install -r requirements.txt

# 3. Copy .env file
Write-Host "`n[3/5] Setting up environment file..." -ForegroundColor Yellow
if (!(Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Created .env file - PLEASE EDIT WITH YOUR CREDENTIALS" -ForegroundColor Yellow
} else {
    Write-Host ".env file already exists" -ForegroundColor Green
}

# 4. Create directories
Write-Host "`n[4/5] Creating HDFS directories (requires Hadoop running)..." -ForegroundColor Yellow
Write-Host "Note: Make sure Hadoop is installed and running first" -ForegroundColor Cyan
Write-Host "  hdfs namenode -format  (first time only)" -ForegroundColor Gray
Write-Host "  `$HADOOP_HOME\sbin\start-dfs.ps1" -ForegroundColor Gray
Write-Host "  `$HADOOP_HOME\sbin\start-yarn.ps1" -ForegroundColor Gray
Write-Host "  hdfs dfs -mkdir -p /retail/raw /retail/staging /retail/processed" -ForegroundColor Gray

# 5. Initialize Airflow
Write-Host "`n[5/5] Initializing Airflow..." -ForegroundColor Yellow
Write-Host "Run these commands manually:" -ForegroundColor Cyan
Write-Host "  airflow db init" -ForegroundColor Gray
Write-Host "  airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com" -ForegroundColor Gray

Write-Host "`n=== Setup Complete! ===" -ForegroundColor Green
Write-Host "`nNext Steps:" -ForegroundColor Yellow
Write-Host "1. Edit .env file with your Snowflake credentials" -ForegroundColor White
Write-Host "2. Start Hadoop and YARN" -ForegroundColor White
Write-Host "3. Upload your CSV data to HDFS: hdfs dfs -put C:\path\to\data.csv /retail/raw/" -ForegroundColor White
Write-Host "4. Initialize and start Airflow" -ForegroundColor White
Write-Host "5. Trigger the DAG in Airflow UI (http://localhost:8080)" -ForegroundColor White

Write-Host "`nFor detailed instructions, see implementation.md and README.md" -ForegroundColor Cyan
