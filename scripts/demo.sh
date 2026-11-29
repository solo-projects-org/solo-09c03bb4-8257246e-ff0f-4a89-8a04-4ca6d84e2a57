#!/usr/bin/env bash
# End-to-end demo of query-before-correction and query-after-correction flows.
# Requires a running API (docker compose publishes :8000 by default).
#
#   BASE=http://127.0.0.1:8000 ./scripts/demo.sh
#
# Safe to re-run: it always rewrites a fixed cycle range of a dedicated feeder.
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
FEEDER="${FEEDER:-DEMO}"
START=100
END=140

pretty() { if command -v jq >/dev/null 2>&1; then jq .; else python3 -m json.tool; fi; }

echo "== 0. health =="
curl -sS "$BASE/health"; echo

echo
echo "== 1. seed clean 100% baseline, cycles $START..$END =="
python3 - "$START" "$END" > /tmp/sag-seed.json <<'PY'
import json, sys
lo, hi = int(sys.argv[1]), int(sys.argv[2])
print(json.dumps({"readings": [
    {"cycle": c, "va": 100, "vb": 100, "vc": 100} for c in range(lo, hi + 1)
]}))
PY
curl -sS -X POST "$BASE/api/feeders/$FEEDER/readings" \
  -H 'Content-Type: application/json' -d @/tmp/sag-seed.json | pretty

echo
echo "== 2. BEFORE correction: query cycles 103..104 (no event yet) =="
curl -sS "$BASE/api/feeders/$FEEDER/events?start=103&end=104" | pretty

echo
echo "== 3. correction A: batch add cycles 105..118, a sag from 105 =="
python3 - > /tmp/sag-a.json <<'PY'
import json
readings = []
for c in range(105, 119):
    if c == 105:
        a, b, cc = 87, 95, 100          # A phase alone drops below 90 -> start
    elif 106 <= c <= 116:
        a, b, cc = (62 if c == 111 else 78), 79, 88   # sag body, C stays in band
    else:
        a, b, cc = 100, 100, 100        # 117/118: all >=92 -> recovery, excluded
    readings.append({"cycle": c, "va": a, "vb": b, "vc": cc})
print(json.dumps({"readings": readings}))
PY
curl -sS -X POST "$BASE/api/feeders/$FEEDER/readings" \
  -H 'Content-Type: application/json' -d @/tmp/sag-a.json | pretty

echo
echo "== 4. AFTER correction A: query cycles 108..110 (inside the event) =="
curl -sS "$BASE/api/feeders/$FEEDER/events?start=108&end=110" | pretty

echo
echo "== 5. correction B: correct cycle 111 up to 100% (splits the event) =="
cat > /tmp/sag-b.json <<'JSON'
{"readings": [{"cycle": 111, "va": 100, "vb": 100, "vc": 100}]}
JSON
curl -sS -X POST "$BASE/api/feeders/$FEEDER/readings" \
  -H 'Content-Type: application/json' -d @/tmp/sag-b.json | pretty

echo
echo "== 6. AFTER correction B: query cycles 100..140 =="
curl -sS "$BASE/api/feeders/$FEEDER/events?start=100&end=140" | pretty

echo
echo "== 7. feeder stats =="
curl -sS "$BASE/api/feeders/$FEEDER/stats" | pretty
echo
