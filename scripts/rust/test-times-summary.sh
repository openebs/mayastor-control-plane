#!/usr/bin/env bash

# Outputs the times of the deployer cluster tests as markdown, for the github job summary.
# Usage: test-times-summary.sh <cluster-test-times.txt> [title]

set -euo pipefail

TIMES="$1"
TITLE="${2:-Deployer test times}"
SLOWEST=10

echo "### $TITLE"
if [ ! -s "$TIMES" ]; then
  echo "No test times were reported."
  exit 0
fi

# Each test binary has its own section:
# == name
#      ran   waited  cluster test times
#    12.3s     5.2s  test::path (for hugepages: 5.2s)
#    12.3s     5.2s  total
# A section which can be folded, with its content from stdin.
section() {
  echo
  echo "<details><summary>$1</summary>"
  echo
  cat
  echo
  echo "</details>"
}

TOTAL="$(awk '
  $3 == "total" { ran += $1; waited += $2; next }
  $1 ~ /^[0-9.]+s$/ { count++ }
  END { printf "%d tests, ran for %.1fs, waited for %.1fs", count, ran, waited }
' "$TIMES")"

{
  echo "| Tests | Count | Ran | Waited |"
  echo "|:--|--:|--:|--:|"
  awk '
    /^== /        { name = $2; count = 0; next }
    $3 == "total" { printf "| %s | %d | %s | %s |\n", name, count, $1, $2; next }
    $1 ~ /^[0-9.]+s$/ { count++ }
  ' "$TIMES"
} | section "<b>Total</b>: $TOTAL"

{
  echo "| Test | Ran | Waited |"
  echo "|:--|--:|:--|"
  awk '
    /^== / { name = $2; next }
    $3 != "total" && $1 ~ /^[0-9.]+s$/ {
      reason = ""
      for (i = 4; i <= NF; i++) reason = reason " " $i
      printf "%s\t| `%s` %s | %s | %s%s |\n", $1 + 0, $3, name, $1, $2, reason
    }
  ' "$TIMES" | sort -rn | head -n "$SLOWEST" | cut -f2-
} | section "<b>Slowest tests</b>"

{
  echo '```'
  cat "$TIMES"
  echo '```'
} | section "<b>All tests</b>"
