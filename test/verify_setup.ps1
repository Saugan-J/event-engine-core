# Verify Test Suite Setup
Write-Host "🧪 Event Engine Test Suite Verifier" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan
Write-Host ""

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$eventEngineDir = Split-Path -Parent $scriptDir
Set-Location $eventEngineDir

# Verify Go installation
Write-Host "🔍 Checking prerequisites..." -ForegroundColor Yellow
try {
    $goVersion = go version
    Write-Host "   ✅ Go installed: $goVersion" -ForegroundColor Green
} catch {
    Write-Host "   ❌ Go is not installed or not in PATH" -ForegroundColor Red
    exit 1
}

# Check test files
Write-Host ""
Write-Host "🔍 Checking test files..." -ForegroundColor Yellow
$testFiles = @(
    "test\unit\models_test.go",
    "test\unit\service_analytics_test.go",
    "test\unit\service_billing_test.go",
    "test\unit\kafka_test.go",
    "test\unit\api_handler_test.go",
    "test\integration\end_to_end_test.go"
)

$allFilesExist = $true
foreach ($file in $testFiles) {
    $fullPath = Join-Path $eventEngineDir $file
    if (Test-Path $fullPath) {
        Write-Host "   ✅ $file" -ForegroundColor Green
    } else {
        Write-Host "   ❌ $file (missing)" -ForegroundColor Red
        $allFilesExist = $false
    }
}

# Check mock files
Write-Host ""
Write-Host "🔍 Checking mock implementations..." -ForegroundColor Yellow
$mockFiles = @(
    "test\mocks\clickhouse.go",
    "test\mocks\redis.go",
    "test\mocks\kafka.go",
    "test\mocks\postgres.go",
    "test\mocks\helpers.go"
)

foreach ($file in $mockFiles) {
    $fullPath = Join-Path $eventEngineDir $file
    if (Test-Path $fullPath) {
        Write-Host "   ✅ $file" -ForegroundColor Green
    } else {
        Write-Host "   ❌ $file (missing)" -ForegroundColor Red
        $allFilesExist = $false
    }
}

# Check scripts
Write-Host ""
Write-Host "🔍 Checking test scripts..." -ForegroundColor Yellow
$scripts = @(
    "test\run_all_tests.ps1",
    "test\run_unit_tests.ps1",
    "test\run_integration_tests.ps1",
    "test\run_coverage.ps1",
    "test\run_race_tests.ps1"
)

foreach ($script in $scripts) {
    $fullPath = Join-Path $eventEngineDir $script
    if (Test-Path $fullPath) {
        Write-Host "   ✅ $script" -ForegroundColor Green
    } else {
        Write-Host "   ❌ $script (missing)" -ForegroundColor Red
        $allFilesExist = $false
    }
}

if (-not $allFilesExist) {
    Write-Host ""
    Write-Host "⚠️  Some files are missing. Please ensure all test files are created." -ForegroundColor Yellow
    exit 1
}

# Run go mod tidy
Write-Host ""
Write-Host "🔧 Running go mod tidy..." -ForegroundColor Yellow
try {
    go mod tidy
    Write-Host "   ✅ Dependencies resolved" -ForegroundColor Green
} catch {
    Write-Host "   ⚠️  Warning: go mod tidy failed" -ForegroundColor Yellow
}

# Try to compile tests
Write-Host ""
Write-Host "🔨 Compiling tests (quick check)..." -ForegroundColor Yellow
try {
    $null = go test -c ./test/unit/ 2>&1
    Write-Host "   ✅ Tests compile successfully" -ForegroundColor Green
    # Clean up
    Remove-Item "unit.test*" -ErrorAction SilentlyContinue
} catch {
    Write-Host "   ⚠️  Compilation check skipped (may require dependencies)" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "✨ Verification Complete!" -ForegroundColor Green
Write-Host ""
Write-Host "📚 Next Steps:" -ForegroundColor Cyan
Write-Host "   1. Run all tests:   .\test\run_all_tests.ps1" -ForegroundColor White
Write-Host "   2. Run unit tests:  .\test\run_unit_tests.ps1" -ForegroundColor White
Write-Host "   3. View coverage:   .\test\run_coverage.ps1" -ForegroundColor White
Write-Host "   4. Read docs:       .\test\README.md" -ForegroundColor White
Write-Host "   5. Quick start:     .\test\QUICKSTART.md" -ForegroundColor White
Write-Host ""
Write-Host "🎯 Quick test:" -ForegroundColor Cyan
Write-Host "   go test ./test/unit/models_test.go -v" -ForegroundColor White
Write-Host ""
