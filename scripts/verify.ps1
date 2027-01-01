<#
.SYNOPSIS
    modern-fep Windows 검증 하네스 스크립트 (PowerShell 5.1+ 호환)

.EXAMPLE
    .\scripts\verify.ps1
    .\scripts\verify.ps1 -Mode quick
    .\scripts\verify.ps1 -Mode full -Rerun
#>
param(
    [ValidateSet("full", "quick")]
    [string]$Mode = "full",

    [switch]$Rerun
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot

try {
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host " modern-fep Verification Harness ($Mode)" -ForegroundColor Cyan
    Write-Host "========================================" -ForegroundColor Cyan

    $gradleArgs = @()
    if ($Mode -eq "quick") {
        $gradleArgs += @("compileKotlin", "compileTestKotlin", "quickTest")
        $reportSubPath = "build\test-results\quickTest"
    } else {
        $gradleArgs += @("check", "bootJar")
        $reportSubPath = "build\test-results\test"
    }

    $reportDirs = @(
        (Join-Path $repoRoot $reportSubPath),
        (Join-Path $repoRoot ("mock-institution\" + $reportSubPath)),
        (Join-Path $repoRoot ("log-bridge\" + $reportSubPath))
    )

    if ($Rerun) {
        $gradleArgs += "--rerun-tasks"
    }
    $gradleArgs += "--no-daemon"

    Write-Host "Command: .\gradlew.bat $($gradleArgs -join ' ')" -ForegroundColor DarkGray
    & ".\gradlew.bat" @gradleArgs
    $gradleExitCode = $LASTEXITCODE

    Write-Host ""
    Write-Host "--- Test Report Summary ($reportSubPath) ---" -ForegroundColor Cyan

    $totalTests = 0
    $totalFailures = 0
    $totalErrors = 0
    $totalSkipped = 0
    $totalTime = 0.0

    foreach ($reportDir in $reportDirs) {
        if (Test-Path $reportDir) {
            $xmlFiles = Get-ChildItem -Path $reportDir -Filter "TEST-*.xml" -ErrorAction SilentlyContinue | Sort-Object Name
            foreach ($file in $xmlFiles) {
                [xml]$xml = Get-Content -Path $file.FullName -Encoding UTF8
                $suite = $xml.testsuite
                $tests = [int]$suite.tests
                $failures = [int]$suite.failures
                $errors = [int]$suite.errors
                $skipped = [int]$suite.skipped
                $time = [double]$suite.time

                $totalTests += $tests
                $totalFailures += $failures
                $totalErrors += $errors
                $totalSkipped += $skipped
                $totalTime += $time

                $status = if (($failures + $errors) -eq 0) { "PASS" } else { "FAIL" }
                $color = if ($status -eq "PASS") { "Green" } else { "Red" }
                Write-Host ("[{0}] {1} (tests={2}, fail={3}, err={4}, skip={5}, time={6:N2}s)" -f $status, $suite.name, $tests, $failures, $errors, $skipped, $time) -ForegroundColor $color
            }
        }
    }

    $passed = $totalTests - $totalFailures - $totalErrors - $totalSkipped
    Write-Host ("TOTAL: tests={0}, passed={1}, failures={2}, errors={3}, skipped={4}, time={5:N2}s" -f $totalTests, $passed, $totalFailures, $totalErrors, $totalSkipped, $totalTime)

    if ($gradleExitCode -ne 0) {
        Write-Host "HARNESS FAILED: Gradle exited with code $gradleExitCode." -ForegroundColor Red
        exit $gradleExitCode
    }

    if ($totalTests -le 0) {
        Write-Host "HARNESS FAILED: No JUnit test results found in $($reportDirs -join ', ')." -ForegroundColor Red
        exit 1
    }

    if (($totalFailures + $totalErrors) -gt 0) {
        Write-Host "HARNESS FAILED: Detected failing test cases." -ForegroundColor Red
        exit 1
    }

    Write-Host "HARNESS PASSED ($Mode)." -ForegroundColor Green
    exit 0
} finally {
    Pop-Location
}
