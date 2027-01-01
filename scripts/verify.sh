#!/usr/bin/env bash
# modern-fep macOS / Linux verification harness
# Usage:
#   ./scripts/verify.sh
#   ./scripts/verify.sh quick
#   ./scripts/verify.sh full --rerun

set -euo pipefail

MODE="full"
RERUN="false"

for arg in "$@"; do
  case "$arg" in
    full|quick)
      MODE="$arg"
      ;;
    --rerun)
      RERUN="true"
      ;;
    -h|--help)
      echo "Usage: $0 [full|quick] [--rerun]"
      exit 0
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      echo "Usage: $0 [full|quick] [--rerun]" >&2
      exit 2
      ;;
  esac
done

REPO_ROOT="$(CDPATH="" cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$REPO_ROOT"

echo "========================================"
echo " modern-fep Verification Harness ($MODE)"
echo "========================================"

if [ "$MODE" = "quick" ]; then
  GRADLE_ARGS=(compileKotlin compileTestKotlin quickTest)
  REPORT_SUBPATH="build/test-results/quickTest"
else
  GRADLE_ARGS=(check bootJar)
  REPORT_SUBPATH="build/test-results/test"
fi

REPORT_DIRS=(
  "$REPO_ROOT/$REPORT_SUBPATH"
  "$REPO_ROOT/mock-institution/$REPORT_SUBPATH"
  "$REPO_ROOT/log-bridge/$REPORT_SUBPATH"
)

if [ "$RERUN" = "true" ]; then
  GRADLE_ARGS+=(--rerun-tasks)
fi
GRADLE_ARGS+=(--no-daemon)

echo "Command: ./gradlew ${GRADLE_ARGS[*]}"
set +e
./gradlew "${GRADLE_ARGS[@]}"
GRADLE_EXIT=$?
set -e

echo ""
echo "--- Test Report Summary ($REPORT_SUBPATH) ---"

TOTAL_TESTS=0
TOTAL_FAILURES=0
TOTAL_ERRORS=0
TOTAL_SKIPPED=0

shopt -s nullglob
for REPORT_DIR in "${REPORT_DIRS[@]}"; do
  if [ -d "$REPORT_DIR" ]; then
    for xml_file in "$REPORT_DIR"/TEST-*.xml; do
      read -r SUITE_NAME TESTS FAILURES ERRORS SKIPPED SUITE_TIME <<EOF
$(awk '
  /<testsuite / {
    name=""; tests=0; failures=0; errors=0; skipped=0; t="0";
    if (match($0, /name="[^"]+"/)) { name = substr($0, RSTART+6, RLENGTH-7) }
    if (match($0, /tests="[0-9]+"/)) { tests = substr($0, RSTART+7, RLENGTH-8) }
    if (match($0, /failures="[0-9]+"/)) { failures = substr($0, RSTART+10, RLENGTH-11) }
    if (match($0, /errors="[0-9]+"/)) { errors = substr($0, RSTART+8, RLENGTH-9) }
    if (match($0, /skipped="[0-9]+"/)) { skipped = substr($0, RSTART+9, RLENGTH-10) }
    if (match($0, /time="[0-9.]+"/)) { t = substr($0, RSTART+6, RLENGTH-7) }
    printf "%s %d %d %d %d %s\n", name, tests, failures, errors, skipped, t
    exit
  }
' "$xml_file")
EOF
      TOTAL_TESTS=$((TOTAL_TESTS + TESTS))
      TOTAL_FAILURES=$((TOTAL_FAILURES + FAILURES))
      TOTAL_ERRORS=$((TOTAL_ERRORS + ERRORS))
      TOTAL_SKIPPED=$((TOTAL_SKIPPED + SKIPPED))

      if [ $((FAILURES + ERRORS)) -eq 0 ]; then
        STATUS="PASS"
      else
        STATUS="FAIL"
      fi
      echo "[$STATUS] $SUITE_NAME (tests=$TESTS, fail=$FAILURES, err=$ERRORS, skip=$SKIPPED, time=${SUITE_TIME}s)"
    done
  fi
done
shopt -u nullglob

PASSED=$((TOTAL_TESTS - TOTAL_FAILURES - TOTAL_ERRORS - TOTAL_SKIPPED))
echo "TOTAL: tests=$TOTAL_TESTS, passed=$PASSED, failures=$TOTAL_FAILURES, errors=$TOTAL_ERRORS, skipped=$TOTAL_SKIPPED"

if [ "$GRADLE_EXIT" -ne 0 ]; then
  echo "HARNESS FAILED: Gradle exited with code $GRADLE_EXIT." >&2
  exit "$GRADLE_EXIT"
fi

if [ "$TOTAL_TESTS" -le 0 ]; then
  echo "HARNESS FAILED: No JUnit test results found in ${REPORT_DIRS[*]}." >&2
  exit 1
fi

if [ $((TOTAL_FAILURES + TOTAL_ERRORS)) -gt 0 ]; then
  echo "HARNESS FAILED: Detected failing test cases." >&2
  exit 1
fi

echo "HARNESS PASSED ($MODE)."
exit 0
