# Run tests with race detector to catch concurrency issues
Write-Host "Running tests with race detector..." -ForegroundColor Cyan
Write-Host ""

# Change to event-engine directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Join-Path (Split-Path -Parent $scriptDir) ""
Set-Location $eventEngineDir

# Run tests with race detector
Write-Host "This may take longer due to race detection overhead..." -ForegroundColor Yellow
Write-Host ""

go test ./test/... -race -v

Write-Host ""
if ($LASTEXITCODE -eq 0) {
    Write-Host "No race conditions detected!" -ForegroundColor Green
} else {
    Write-Host "Race conditions detected! Please review the output above." -ForegroundColor Red
}
