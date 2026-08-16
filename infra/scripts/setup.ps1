# ====================================================================
# Clickstream ELT Pipeline - Infrastructure Setup Script (Windows PowerShell)
# ====================================================================

Write-Host "🚀 Initializing Clickstream ELT Pipeline Environment..." -ForegroundColor Green

# 1. Check Docker & Docker Compose
Write-Host "`nStep 1: Checking Docker status..." -ForegroundColor Yellow
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "❌ Docker is not installed or not in PATH. Please install Docker Desktop." -ForegroundColor Red
    exit 1
}

try {
    docker info | Out-Null
    Write-Host "✅ Docker Desktop is running." -ForegroundColor Green
} catch {
    Write-Host "❌ Docker Desktop is not running. Please start Docker Desktop and retry." -ForegroundColor Red
    exit 1
}

# 2. Check Python Environment
Write-Host "`nStep 2: Checking Python installation..." -ForegroundColor Yellow
$pythonVersion = python --version 2>&1
Write-Host "✅ Using $pythonVersion" -ForegroundColor Green

# 3. Create Local Directories
Write-Host "`nStep 3: Creating local Data Lake directories..." -ForegroundColor Yellow
New-Item -ItemType Directory -Force -Path "./data_lake/raw_events" | Out-Null
New-Item -ItemType Directory -Force -Path "./data_lake/checkpoints" | Out-Null
Write-Host "✅ Data Lake directory structure ready." -ForegroundColor Green

# 4. Start Docker Containers
Write-Host "`nStep 4: Starting Kafka & Infrastructure containers..." -ForegroundColor Yellow
docker-compose -f infra/docker/docker-compose.yml up -d

Write-Host "`nWaiting 10 seconds for Kafka & MinIO services to initialize..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

docker-compose -f infra/docker/docker-compose.yml ps

Write-Host "`n🎉 Setup complete! You can now run the pipeline master orchestrator:" -ForegroundColor Green
Write-Host "   python run_pipeline.py --burst" -ForegroundColor Cyan
