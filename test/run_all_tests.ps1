# Run all tests with verbose output
Write-Host "Running all Event Engine tests..." -ForegroundColor Cyan
Write-Host ""

# Change to event-engine directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Join-Path (Split-Path -Parent $scriptDir) ""
Set-Location $eventEngineDir

# Run tests
Write-Host "=== Running Unit Tests ===" -ForegroundColor Green
go test ./test/unit/... -v -count=1

Write-Host ""
Write-Host "=== Running Integration Tests ===" -ForegroundColor Green
go test ./test/integration/... -v -count=1

Write-Host ""
Write-Host "=== Test Summary ===" -ForegroundColor Cyan
go test ./test/... -cover

Write-Host ""
Write-Host "Tests completed!" -ForegroundColor Green
