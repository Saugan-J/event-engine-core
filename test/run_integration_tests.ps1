# Run integration tests only
Write-Host "Running Integration Tests..." -ForegroundColor Cyan
Write-Host ""

# Change to event-engine directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Join-Path (Split-Path -Parent $scriptDir) ""
Set-Location $eventEngineDir

# Run integration tests with verbose output
go test ./test/integration/... -v -count=1 -timeout=30s

Write-Host ""
Write-Host "Integration tests completed!" -ForegroundColor Green
