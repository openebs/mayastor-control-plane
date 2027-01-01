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
echo
echo "| Tests | Count | Ran | Waited |"
echo "|:--|--:|--:|--:|"
awk '
  /^== /         { name = $2; count = 0; next }
  $3 == "total"  { printf "| %s | %d | %s | %s |\n", name, count, $1, $2; all += count; ran += $1; waited += $2; next }
  $1 ~ /^[0-9.]+s$/ { count++ }
  END            { printf "| **Total** | **%d** | **%.1fs** | **%.1fs** |\n", all, ran, waited }
' "$TIMES"

echo
echo "**Slowest tests**"
echo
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

echo
echo "<details><summary>All tests</summary>"
echo
echo '```'
cat "$TIMES"
echo '```'
echo
echo "</details>"
