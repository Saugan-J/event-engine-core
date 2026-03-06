# Run tests with coverage report
Write-Host "Running tests with coverage analysis..." -ForegroundColor Cyan
Write-Host ""

# Change to event-engine directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Join-Path (Split-Path -Parent $scriptDir) ""
Set-Location $eventEngineDir

# Run tests with coverage
Write-Host "Generating coverage report..." -ForegroundColor Green
go test ./test/... -coverprofile=coverage.out -covermode=atomic

# Display coverage summary
Write-Host ""
Write-Host "=== Coverage Summary ===" -ForegroundColor Cyan
go tool cover -func=coverage.out | Select-Object -Last 1

# Generate HTML coverage report
Write-Host ""
Write-Host "Generating HTML coverage report..." -ForegroundColor Green
go tool cover -html=coverage.out -o coverage.html

Write-Host ""
Write-Host "Coverage report generated: coverage.html" -ForegroundColor Green
Write-Host "Opening in browser..." -ForegroundColor Yellow

# Open in default browser
Start-Process coverage.html
