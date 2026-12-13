#!/bin/bash
# usage: .clockrun.sh "<class glob>" clock1 clock2 ...  (none = real clock)
glob="$1"; shift
for c in "$@"; do
  echo "Total: CLOCK $c"
  if [ "$c" = none ]; then unset DARLING_TEST_CLOCK_UTC; else export DARLING_TEST_CLOCK_UTC=$c; fi
  ./Darling.Tests.exe -class "$glob" > o.txt 2>&1 </dev/null
  grep -E "Total:|\[FAIL\]" o.txt | cut -c1-200
  grep -E "Expected|Actual|RecentDurationMs" o.txt | head -4 | cut -c1-400 | sed 's/^/Total: /'
done
