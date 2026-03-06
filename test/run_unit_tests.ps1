# Run unit tests only
Write-Host "Running Unit Tests..." -ForegroundColor Cyan
Write-Host ""

# Change to event-engine directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Join-Path (Split-Path -Parent $scriptDir) ""
Set-Location $eventEngineDir

# Run unit tests with verbose output
go test ./test/unit/... -v -count=1

Write-Host ""
Write-Host "Unit tests completed!" -ForegroundColor Green
