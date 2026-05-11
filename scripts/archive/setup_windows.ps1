<#
Windows setup script for the retail-sales-pipeline project.

Usage: Run in PowerShell as administrator or with an elevated prompt when setting system-wide env vars.

This script will:
- Create and activate a venv in `.venv`
- Upgrade pip and install `-r requirements.txt`
- Initialize Airflow DB and create an admin user (if not present)
- Run the project's Airflow bootstrap to create connections

Note: Airflow on native Windows is limited. If you hit problems, run the same steps inside WSL2 (Ubuntu).
#>

param(
    [switch]$NoInstall,
    [switch]$NoAirflowInit
)

Write-Host "Setting up virtual environment and dependencies..."

if (-Not (Test-Path -Path .venv)) {
    python -m venv .venv
}

Write-Host "Activating venv..."
. .\.venv\Scripts\Activate.ps1

if (-Not $NoInstall) {
    python -m pip install --upgrade pip
    pip install -r requirements.txt
}

Write-Host "Ensure AIRFLOW_HOME and executor are configured."
if (-not $env:AIRFLOW_HOME) {
    Write-Host "Setting AIRFLOW_HOME to C:\airflow"
    setx AIRFLOW_HOME "C:\airflow"
}
if (-not $env:AIRFLOW__CORE__EXECUTOR) {
    Write-Host "Setting AIRFLOW__CORE__EXECUTOR to LocalExecutor"
    setx AIRFLOW__CORE__EXECUTOR "LocalExecutor"
}

Write-Host "Restart your PowerShell session to pick up setx variables if needed."

if (-Not $NoAirflowInit) {
    Write-Host "Initializing Airflow DB (this will create SQLite DB under AIRFLOW_HOME)"
    airflow db init

    Write-Host "Creating default admin user (if not exists)"
    airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin || Write-Host "User creation may have failed or user exists."

    Write-Host "Bootstrapping Airflow connections and variables (dry-run shown first)"
    python .\airflow\setup_airflow_windows.py
    Write-Host "If dry-run looks good, re-run the script with --apply:"
    Write-Host "    python .\airflow\setup_airflow_windows.py --apply"
}

Write-Host "Setup complete. Start the scheduler and webserver in separate terminals:"
Write-Host "  airflow scheduler"
Write-Host "  airflow webserver --port 8080"

Write-Host "Open http://localhost:8080 and enable the DAGs: retail_sales_local (recommended) or retail_sales_pipeline."
