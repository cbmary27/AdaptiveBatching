#!/usr/bin/env bash
# Run the Go tests that cover our batching changes. No Kafka or CloudLab
# needed; takes about 1-2 minutes. Run from holostream/:
#
#   scripts/run_tests.sh
#
# 1. Unit tests: collectors (runtime batch size, flush paths, timeout), the
#    timeout controller, operators, keyBy partitioning, wire format, benchmark
#    helpers.
# 2. In-process pipeline tests: each starts a coordinator and workers on
#    fixed localhost ports, so they run one test at a time (two tests of one
#    package in the same `go test` call collide on the ports).
#
# Not included (original HoloStream tests, not touched by our changes):
# - api/stateClient TestWindowStateClient_KeyPrefixFormat fails with "pebble
#   lock held by current process".
# - internal/network TestCloseConnection is flaky: its client can dial before
#   its server listens. The wire-format test of that package (TestTupleTimestamp)
#   is included.
set -uo pipefail
cd "$(dirname "$0")/.."

UNIT=(./api/collector ./api/controller ./api/dataflow ./api/keyAssigner ./api/timestampAssigner
      ./internal/keyby/... ./batchExperiments/...)
PIPELINE=(./test/runtimeBatchSizeTest ./test/keybyCollectorTest ./test/statefulMapTest
          ./test/filterTest ./query/taxi/query)

failed=()
echo "==> unit tests"
if go test -count=1 -p 1 "${UNIT[@]}" > /tmp/holostream_unit.log 2>&1; then
  grep -E "^(ok|FAIL)" /tmp/holostream_unit.log
else
  grep -E "^(ok|FAIL|--- FAIL)" /tmp/holostream_unit.log
  echo "(full log: /tmp/holostream_unit.log)"
  failed+=("unit tests")
fi

if go test -count=1 -run '^TestTupleTimestamp$' ./internal/network > /tmp/holostream_net.log 2>&1; then
  grep -E "^ok" /tmp/holostream_net.log
else
  cat /tmp/holostream_net.log; failed+=("internal/network TestTupleTimestamp")
fi

echo "==> pipeline tests (one at a time)"
for pkg in "${PIPELINE[@]}"; do
  for t in $(go test -list . "$pkg" | grep '^Test'); do
    if go test -count=1 -run "^${t}\$" "$pkg" > /tmp/holostream_test.log 2>&1; then
      echo "ok    $pkg $t"
    else
      echo "FAIL  $pkg $t (log: /tmp/holostream_test.log)"
      failed+=("$pkg $t")
      cp /tmp/holostream_test.log "/tmp/holostream_test_${t}.log"
    fi
  done
done

echo
if [ ${#failed[@]} -eq 0 ]; then
  echo "All tests passed."
else
  echo "Failed: ${failed[*]}"
  exit 1
fi
