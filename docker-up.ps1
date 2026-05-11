<#
.SYNOPSIS
    Retail Sales Pipeline - Docker Quick Start for Windows
.DESCRIPTION
    One-command setup to start the entire pipeline in Docker:
    - Builds all images
    - Starts PostgreSQL + Airflow (API server + scheduler)
    - Opens Airflow UI in browser
.NOTES
    Requires: Docker Desktop (with WSL2 backend)
    First run takes 5-10 minutes to build images.
#>

param(
    [switch]$Build,
    [switch]$Down,
    [switch]$Logs,
    [switch]$Clean,
    [switch]$Help
)

if ($Help) {
    Write-Host @'
Retail Sales Pipeline - Docker Quick Start
===========================================
  .\docker-up.ps1            Start all services (build + up)
  .\docker-up.ps1 -Down      Stop all services
  .\docker-up.ps1 -Clean     Stop + remove volumes (clean slate)
  .\docker-up.ps1 -Logs      View live logs
  .\docker-up.ps1 -Help      Show this help

After start: open http://localhost:8080
  Username: admin
  Password: admin
  Enable the "retail_sales_pipeline" DAG and trigger a run.
'@
    exit 0
}

Write-Host "========================================" -ForegroundColor Green
Write-Host " Retail Sales Pipeline - Docker Setup" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green

$ErrorActionPreference = "Stop"

# Check Docker
Write-Host "[1/3] Checking Docker..." -ForegroundColor Yellow
$dockerVersion = docker --version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Docker not found. Install Docker Desktop from https://www.docker.com/products/docker-desktop/" -ForegroundColor Red
    exit 1
}
Write-Host "  $dockerVersion" -ForegroundColor Green

$dockerComposeVersion = docker compose version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Docker Compose not found. Update Docker Desktop." -ForegroundColor Red
    exit 1
}
Write-Host "  $dockerComposeVersion" -ForegroundColor Green

# Check .env.docker
Write-Host "[2/3] Checking configuration..." -ForegroundColor Yellow
if (-not (Test-Path ".env.docker")) {
    Write-Host "ERROR: .env.docker not found!" -ForegroundColor Red
    exit 1
}
$envContent = Get-Content ".env.docker" -Raw
if ($envContent -match "CHANGE_ME") {
    Write-Host "WARNING: .env.docker contains placeholder 'CHANGE_ME' for Snowflake password." -ForegroundColor Yellow
    Write-Host "  Edit .env.docker with your real Snowflake credentials before running." -ForegroundColor Yellow
}

# Action
Write-Host "[3/3] Executing docker compose..." -ForegroundColor Yellow

if ($Down) {
    Write-Host "  Stopping all services..." -ForegroundColor Cyan
    docker compose down
    Write-Host "All services stopped." -ForegroundColor Green
    exit 0
}

if ($Clean) {
    Write-Host "  Stopping and cleaning volumes..." -ForegroundColor Cyan
    docker compose down -v
    Write-Host "All services stopped and volumes removed." -ForegroundColor Green
    exit 0
}

if ($Logs) {
    Write-Host "  Viewing logs (Ctrl+C to exit)..." -ForegroundColor Cyan
    docker compose logs -f
    exit 0
}

Write-Host "  Starting services..." -ForegroundColor Cyan
Write-Host "  (First run builds images. Rebuild with -Build if you changed code.)" -ForegroundColor Gray
if ($Build) {
    docker compose up --build -d
} else {
    docker compose up -d
}
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: docker compose up failed. Check the output above." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "========================================" -ForegroundColor Green
Write-Host " SERVICES STARTED" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green
Write-Host ""
Write-Host "  Airflow UI:  http://localhost:8081" -ForegroundColor White
Write-Host "  Username:    admin" -ForegroundColor Gray
Write-Host "  Password:    admin" -ForegroundColor Gray
Write-Host ""
Write-Host "  Commands:" -ForegroundColor Yellow
Write-Host "    docker compose ps                          List services" -ForegroundColor Gray
Write-Host "    docker compose logs -f                     View logs" -ForegroundColor Gray
Write-Host "    docker compose down                        Stop all" -ForegroundColor Gray
Write-Host "    .\docker-up.ps1 -Clean                     Full reset" -ForegroundColor Gray
Write-Host ""
Write-Host "  After login: enable the 'retail_sales_pipeline' DAG and trigger a run." -ForegroundColor White
Write-Host ""
