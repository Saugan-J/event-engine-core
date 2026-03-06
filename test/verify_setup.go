package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

func main() {
	fmt.Println("🧪 Event Engine Test Suite Verifier")
	fmt.Println("====================================")
	fmt.Println()

	// Get the directory
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		fmt.Println("❌ Failed to get current directory")
		os.Exit(1)
	}
	testDir := filepath.Dir(filename)
	eventEngineDir := filepath.Dir(testDir)

	fmt.Printf("📁 Event Engine Directory: %s\n", eventEngineDir)
	fmt.Printf("📁 Test Directory: %s\n", testDir)
	fmt.Println()

	// Check if Go is installed
	fmt.Print("🔍 Checking Go installation... ")
	cmd := exec.Command("go", "version")
	output, err := cmd.Output()
	if err != nil {
		fmt.Println("❌ FAILED")
		fmt.Println("   Go is not installed or not in PATH")
		os.Exit(1)
	}
	fmt.Printf("✅ %s\n", string(output))

	// Check go.mod exists
	fmt.Print("🔍 Checking go.mod... ")
	goModPath := filepath.Join(eventEngineDir, "go.mod")
	if _, err := os.Stat(goModPath); os.IsNotExist(err) {
		fmt.Println("❌ FAILED")
		fmt.Println("   go.mod not found")
		os.Exit(1)
	}
	fmt.Println("✅ Found")

	// Check test files exist
	fmt.Println()
	fmt.Println("🔍 Checking test files...")
	testFiles := []string{
		"unit/models_test.go",
		"unit/service_analytics_test.go",
		"unit/service_billing_test.go",
		"unit/kafka_test.go",
		"unit/api_handler_test.go",
		"integration/end_to_end_test.go",
	}

	for _, file := range testFiles {
		fmt.Printf("   %-35s ", file)
		fullPath := filepath.Join(testDir, file)
		if _, err := os.Stat(fullPath); os.IsNotExist(err) {
			fmt.Println("❌ Missing")
		} else {
			fmt.Println("✅ Found")
		}
	}

	// Check mock files
	fmt.Println()
	fmt.Println("🔍 Checking mock implementations...")
	mockFiles := []string{
		"mocks/clickhouse.go",
		"mocks/redis.go",
		"mocks/kafka.go",
		"mocks/postgres.go",
		"mocks/helpers.go",
	}

	for _, file := range mockFiles {
		fmt.Printf("   %-35s ", file)
		fullPath := filepath.Join(testDir, file)
		if _, err := os.Stat(fullPath); os.IsNotExist(err) {
			fmt.Println("❌ Missing")
		} else {
			fmt.Println("✅ Found")
		}
	}

	// Check PowerShell scripts
	fmt.Println()
	fmt.Println("🔍 Checking test scripts...")
	scripts := []string{
		"run_all_tests.ps1",
		"run_unit_tests.ps1",
		"run_integration_tests.ps1",
		"run_coverage.ps1",
		"run_race_tests.ps1",
	}

	for _, script := range scripts {
		fmt.Printf("   %-35s ", script)
		fullPath := filepath.Join(testDir, script)
		if _, err := os.Stat(fullPath); os.IsNotExist(err) {
			fmt.Println("❌ Missing")
		} else {
			fmt.Println("✅ Found")
		}
	}

	// Run go mod tidy
	fmt.Println()
	fmt.Print("🔧 Running go mod tidy... ")
	os.Chdir(eventEngineDir)
	cmd = exec.Command("go", "mod", "tidy")
	if err := cmd.Run(); err != nil {
		fmt.Println("⚠️  Warning")
		fmt.Printf("   %v\n", err)
	} else {
		fmt.Println("✅ Done")
	}

	// Try to compile tests (don't run yet)
	fmt.Println()
	fmt.Print("🔨 Compiling tests... ")
	cmd = exec.Command("go", "test", "-c", "./test/unit/")
	if err := cmd.Run(); err != nil {
		fmt.Println("❌ FAILED")
		fmt.Printf("   %v\n", err)
		fmt.Println()
		fmt.Println("⚠️  Tests may have compilation errors. Run manually to see details:")
		fmt.Println("   go test ./test/unit/... -v")
	} else {
		fmt.Println("✅ Success")
		// Clean up test binary
		os.Remove("unit.test")
		os.Remove("unit.test.exe")
	}

	fmt.Println()
	fmt.Println("✨ Verification Complete!")
	fmt.Println()
	fmt.Println("📚 Next Steps:")
	fmt.Println("   1. Run tests: .\\test\\run_all_tests.ps1")
	fmt.Println("   2. View coverage: .\\test\\run_coverage.ps1")
	fmt.Println("   3. Read docs: .\\test\\README.md")
	fmt.Println("   4. Quick start: .\\test\\QUICKSTART.md")
	fmt.Println()
	fmt.Println("🎯 To run a quick test now:")
	fmt.Println("   go test ./test/unit/models_test.go -v")
	fmt.Println()
}
