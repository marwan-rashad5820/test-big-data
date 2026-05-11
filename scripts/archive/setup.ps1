# Retail Sales Pipeline - Quick Start (PowerShell)
# Run this to either use Docker (recommended) or local dev
Write-Host "=== Retail Sales Pipeline ===" -ForegroundColor Green
Write-Host ""
Write-Host "Choose your setup:" -ForegroundColor Yellow
Write-Host "  1. Docker (recommended for Windows)" -ForegroundColor White
Write-Host "  2. WSL2 with Hadoop/Spark" -ForegroundColor White
Write-Host "  3. Local development (pip install)" -ForegroundColor White
Write-Host ""

$choice = Read-Host "Enter 1, 2, or 3"

if ($choice -eq "1") {
    Write-Host "`nStarting Docker setup..." -ForegroundColor Green
    Write-Host "Running: .\docker-up.ps1"
    if (Test-Path ".\docker-up.ps1") {
        .\docker-up.ps1
    } else {
        Write-Host "ERROR: docker-up.ps1 not found. Run 'docker compose up --build -d' manually." -ForegroundColor Red
    }
} elseif ($choice -eq "2") {
    Write-Host "`nFor WSL2 setup, see WSL2_SETUP.md and run:" -ForegroundColor Green
    Write-Host "  wsl bash airflow/wsl_setup.sh" -ForegroundColor White
} elseif ($choice -eq "3") {
    Write-Host "`nLocal development setup..." -ForegroundColor Green
    Write-Host "[1/3] Checking Python..." -ForegroundColor Yellow
    python --version 2>$null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERROR: Python not found. Install Python 3.11+" -ForegroundColor Red
        exit 1
    }

    Write-Host "[2/3] Installing dependencies..." -ForegroundColor Yellow
    pip install -r requirements.txt

    Write-Host "[3/3] Setting up .env..." -ForegroundColor Yellow
    if (!(Test-Path ".env")) {
        Copy-Item ".env.example" ".env"
        Write-Host "Created .env - EDIT WITH YOUR CREDENTIALS" -ForegroundColor Yellow
    } else {
        Write-Host ".env already exists" -ForegroundColor Green
    }

    Write-Host "`nRun the pipeline: python run_full_pipeline.py" -ForegroundColor White
    Write-Host "Or test Spark: python main.py" -ForegroundColor White
} else {
    Write-Host "Invalid choice." -ForegroundColor Red
}
