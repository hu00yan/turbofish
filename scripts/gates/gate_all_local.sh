#!/usr/bin/env bash
# Unified local verification gate:
#   1. moon check --target native
#   2. bash scripts/gates/gate_sim_chaos.sh
#   3. moon build --target native --release cmd/serve
#   4. 5-batch write + 10-query blackbox e2e against serve.exe under
#      SPND_STORE="chaos:503=0.15,412=0.15,trunc=0.10"
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/env.sh

ROOT="$(pwd)"
TMP="$(mktemp -d "/tmp/tf-gate-all-XXXXXX")"
SERVE_PORT="${SPND_GATE_PORT:-18085}"
SERVE_PID=""

cleanup() {
  set +e
  if [[ -n "$SERVE_PID" ]] && kill -0 "$SERVE_PID" 2>/dev/null; then
    kill -TERM "$SERVE_PID" 2>/dev/null
    for _ in $(seq 1 50); do
      kill -0 "$SERVE_PID" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$SERVE_PID" 2>/dev/null
    wait "$SERVE_PID" 2>/dev/null
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT INT TERM

fail() {
  echo "[gate_all_local][FAIL] $*"
  if [[ -f "$TMP/serve.log" ]]; then
    echo "--- $TMP/serve.log (tail)"
    tail -n 40 "$TMP/serve.log"
  fi
  exit 1
}

wait_http() {
  local url="$1" name="$2" tries="${3:-150}"
  for _ in $(seq 1 "$tries"); do
    if python3 "$ROOT/scripts/gates/_http_probe.py" "$url" 2>/dev/null; then
      return 0
    fi
    sleep 0.2
  done
  fail "timeout waiting for $name ($url)"
}

echo "== [gate_all_local] 1/4 moon check --target native"
moon check --target native

echo "== [gate_all_local] 2/4 bash scripts/gates/gate_sim_chaos.sh"
bash scripts/gates/gate_sim_chaos.sh

echo "== [gate_all_local] 3/4 moon build --target native --release cmd/serve"
moon build --target native --release cmd/serve
SERVE_BIN="$ROOT/_build/native/release/build/cmd/serve/serve.exe"
[[ -x "$SERVE_BIN" ]] || fail "missing binary: $SERVE_BIN"

echo "== [gate_all_local] 4/4 chaos serve.exe e2e (5 writes + 10 queries)"
SPND_PORT="$SERVE_PORT" \
SPND_STORE="chaos:503=0.15,412=0.15,trunc=0.10" \
  "$SERVE_BIN" >"$TMP/serve.log" 2>&1 &
SERVE_PID=$!

wait_http "http://127.0.0.1:$SERVE_PORT/metrics" "serve" 150

python3 - "$SERVE_PORT" <<'PY' || fail "chaos e2e failed"
import json
import sys
import urllib.error
import urllib.request

port = int(sys.argv[1])
ns = "chaos_e2e"
base = f"http://127.0.0.1:{port}/v1/namespaces/{ns}"


def post(action, payload):
    req = urllib.request.Request(
        f"{base}/{action}",
        data=json.dumps(payload).encode(),
        headers={"content-type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        raise RuntimeError(f"POST {action} HTTP {e.code}: {body}") from e


create_resp = post("create", {"fts_tokenizer": "word", "distance_metric": "cosine"})
assert create_resp.get("ok") is True or create_resp.get("namespace") == ns or "head" in create_resp, (
    f"unexpected create response: {create_resp}"
)

writes_ok = 0
total_ingested = 0
for b in range(5):
    rows = []
    for i in range(10):
        n = b * 10 + i
        v = [0.0] * 8
        v[n % 8] = 1.0
        rows.append(
            {
                "id": n + 1,
                "text": f"document number {n} about turbofish chaos resilience",
                "vector": v,
                "category": "even" if n % 2 == 0 else "odd",
                "ts": 1700000000 + n,
            }
        )
    resp = post("write", {"rows": rows})
    assert resp.get("head"), f"batch {b}: missing head in {resp}"
    ingested = resp.get("ingested", 0)
    assert ingested == 10, f"batch {b}: expected ingested=10, got {ingested}"
    writes_ok += 1
    total_ingested += ingested

assert writes_ok == 5, f"expected 5/5 writes, got {writes_ok}/5"
assert total_ingested == 50, f"expected 50 total ingested, got {total_ingested}"

queries_ok = 0
for q in range(10):
    if q % 3 == 0:
        resp = post("query", {"text": "turbofish chaos resilience", "top_k": 10})
        rows = resp.get("rows", [])
        assert len(rows) == 10, f"query {q} (bm25): expected 10 rows, got {len(rows)}"
    elif q % 3 == 1:
        v = [0.0] * 8
        v[q % 8] = 1.0
        resp = post("query", {"vector": v, "top_k": 5})
        rows = resp.get("rows", [])
        assert len(rows) == 5, f"query {q} (vector): expected 5 rows, got {len(rows)}"
    else:
        resp = post("query", {"aggregations": ["Count"]})
        assert resp.get("count") == 50, f"query {q} (count): expected 50, got {resp.get('count')}"
    queries_ok += 1

assert queries_ok == 10, f"expected 10/10 queries, got {queries_ok}/10"
print(f"[gate_all_local] chaos e2e ok: writes={writes_ok}/5 (docs={total_ingested}), queries={queries_ok}/10")
PY

echo "GATE_ALL_LOCAL: PASS"
