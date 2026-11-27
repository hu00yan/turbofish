#!/usr/bin/env bash
# End-to-end scaled benchmark against live Cloudflare R2 (or any S3 endpoint):
#   1. Starts serve.exe (SPND_STORE=s3, SPND_CACHE_DIR=/tmp/nvme-cache, CPUQuota=10%, MemoryMax=256M)
#   2. Ingests 2,000 docs (128d + text) in 2 batches of 1,000
#   3. Runs 10 strong queries (consistency="strong") capturing Server-Timing & traceparent
#   4. Runs 20 warm queries (consistency="eventual")
#   5. Scrapes GET /metrics and prints S3 & NVMe counters
#   6. Tests copy_from -> delete_by_filter -> cold restart serve.exe -> aggregate on branch
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f scripts/env.sh ]]; then
  # shellcheck disable=SC1091
  source scripts/env.sh
fi

ROOT="$(pwd)"
SERVE_BIN="${SERVE_BIN:-$ROOT/_build/native/release/build/cmd/serve/serve.exe}"
if [[ ! -x "$SERVE_BIN" ]]; then
  echo "[bench_r2_scaled] missing binary: $SERVE_BIN (run: moon build --target native --release cmd/serve)" >&2
  exit 1
fi

export S3_ENDPOINT="${S3_ENDPOINT:-https://turbofish-r2-bridge.hacker-news-roo.workers.dev}"
export S3_BUCKET="${S3_BUCKET:-turbofish-r2verify}"
export S3_REGION="${S3_REGION:-auto}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-turbofish}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-turbofish}"

PORT="${SPND_PORT:-18090}"
CACHE_DIR="${SPND_CACHE_DIR:-/tmp/nvme-cache}"
RUN_ID="${BENCH_RUN_ID:-$(date +%s)_$$}"
NS="r2_bench_${RUN_ID}"
BRANCH_NS="${NS}_branch"
LOG_DIR="$(mktemp -d "/tmp/tf-r2-bench-XXXXXX")"
SERVE_PID=""

rm -rf "$CACHE_DIR"
mkdir -p "$CACHE_DIR"

stop_serve() {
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
  SERVE_PID=""
}

cleanup() {
  stop_serve
  rm -rf "$LOG_DIR"
}
trap cleanup EXIT INT TERM

start_serve() {
  local log_file="$1"
  local env_args=(
    "SPND_PORT=$PORT"
    "SPND_STORE=s3"
    "SPND_CACHE_DIR=$CACHE_DIR"
    "S3_ENDPOINT=$S3_ENDPOINT"
    "S3_BUCKET=$S3_BUCKET"
    "S3_REGION=$S3_REGION"
    "AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID"
    "AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY"
  )
  if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --scope -p CPUQuota=10% -p MemoryMax=256M true >/dev/null 2>&1; then
    echo "[bench_r2_scaled] starting serve.exe under systemd-run --user (CPUQuota=10%, MemoryMax=256M)"
    env "${env_args[@]}" systemd-run --user --scope -p CPUQuota=10% -p MemoryMax=256M "$SERVE_BIN" >"$log_file" 2>&1 &
  elif command -v sudo >/dev/null 2>&1 && command -v systemd-run >/dev/null 2>&1 && sudo -n systemd-run --scope -p CPUQuota=10% -p MemoryMax=256M true >/dev/null 2>&1; then
    echo "[bench_r2_scaled] starting serve.exe under sudo systemd-run (CPUQuota=10%, MemoryMax=256M)"
    sudo -n env "${env_args[@]}" systemd-run --scope -p CPUQuota=10% -p MemoryMax=256M "$SERVE_BIN" >"$log_file" 2>&1 &
  else
    echo "[bench_r2_scaled] systemd-run cgroup v2 unavailable; starting serve.exe directly"
    env "${env_args[@]}" "$SERVE_BIN" >"$log_file" 2>&1 &
  fi
  SERVE_PID=$!

  for _ in $(seq 1 150); do
    if python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:${PORT}/metrics', timeout=2).read()" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "$SERVE_PID" 2>/dev/null; then
      echo "[bench_r2_scaled] serve.exe exited prematurely:" >&2
      tail -n 40 "$log_file" >&2 || true
      return 1
    fi
    sleep 0.2
  done
  echo "[bench_r2_scaled] timeout waiting for serve.exe on port $PORT" >&2
  tail -n 40 "$log_file" >&2 || true
  return 1
}

echo "=== Turbofish R2 Scaled E2E Benchmark ==="
echo "S3_ENDPOINT=$S3_ENDPOINT S3_BUCKET=$S3_BUCKET NS=$NS"

start_serve "$LOG_DIR/serve_1.log"

python3 - "$PORT" "$NS" "$BRANCH_NS" <<'PY'
import json
import math
import statistics
import sys
import time
import urllib.error
import urllib.request

port = int(sys.argv[1])
ns = sys.argv[2]
branch_ns = sys.argv[3]
base = f"http://127.0.0.1:{port}/v1/namespaces/{ns}"
branch_base = f"http://127.0.0.1:{port}/v1/namespaces/{branch_ns}"


def request_json(url, payload=None, method="POST", headers=None):
    hdrs = {"content-type": "application/json"}
    if headers:
        hdrs.update(headers)
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            body = r.read().decode()
            resp_headers = {k.lower(): v for k, v in r.headers.items()}
            return json.loads(body), resp_headers, elapsed_ms
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        raise RuntimeError(f"{method} {url} HTTP {e.code}: {body}") from e


def make_vec(idx, dim=128):
    v = [0.0] * dim
    v[idx % dim] = 1.0
    v[(idx * 7 + 3) % dim] += 0.5
    norm = math.sqrt(sum(x * x for x in v))
    return [round(x / norm, 6) for x in v]


# 1. Create namespace
resp, _, dt = request_json(f"{base}/create", {"fts_tokenizer": "word", "distance_metric": "cosine"})
print(f"[create] ok ({dt:.1f} ms): {resp}")

# 2. Ingest 2,000 docs (128d + text) in 2 batches of 1,000
total_ingested = 0
for b in range(2):
    rows = []
    for i in range(1000):
        n = b * 1000 + i
        rows.append({
            "id": n + 1,
            "text": f"turbofish r2 scaled doc {n} topic_{n % 20} cloudflare nvme cas",
            "vector": make_vec(n, 128),
            "category": "even" if n % 2 == 0 else "odd",
            "ts": 1700000000 + n,
        })
    w_resp, w_hdrs, w_ms = request_json(f"{base}/write", {"rows": rows})
    ing = w_resp.get("ingested", 0)
    assert ing == 1000, f"batch {b} expected 1000 ingested, got {w_resp}"
    total_ingested += ing
    print(f"[ingest] batch {b+1}/2: ingested={ing} elapsed={w_ms:.1f}ms head={w_resp.get('head')} server-timing={w_hdrs.get('server-timing', '')}")

assert total_ingested == 2000

# 3. Run 10 strong queries capturing Server-Timing & traceparent
strong_lat = []
for q in range(10):
    q_resp, q_hdrs, q_ms = request_json(
        f"{base}/query",
        {
            "vector": make_vec(q * 13, 128),
            "top_k": 10,
            "consistency": "strong",
        },
        headers={"traceparent": f"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b{q}-01"},
    )
    rows = q_resp.get("rows", [])
    assert len(rows) == 10, f"strong query {q} expected 10 rows, got {len(rows)}"
    st = q_hdrs.get("server-timing", "")
    tp = q_hdrs.get("traceparent", "")
    assert st, f"strong query {q} missing Server-Timing header"
    assert tp, f"strong query {q} missing traceparent header"
    strong_lat.append(q_ms)
    if q == 0 or q == 9:
        print(f"[strong_query {q+1}/10] {q_ms:.1f}ms rows={len(rows)} traceparent={tp} Server-Timing={st}")

print(f"[strong_query summary] count=10 min={min(strong_lat):.1f}ms p50={statistics.median(strong_lat):.1f}ms max={max(strong_lat):.1f}ms")

# 4. Run 20 warm queries (consistency="eventual")
warm_lat = []
for q in range(20):
    q_resp, q_hdrs, q_ms = request_json(
        f"{base}/query",
        {
            "vector": make_vec((q % 5) * 13, 128),
            "top_k": 10,
            "consistency": "eventual",
        },
    )
    rows = q_resp.get("rows", [])
    assert len(rows) == 10, f"warm query {q} expected 10 rows, got {len(rows)}"
    warm_lat.append(q_ms)

print(f"[warm_query summary] count=20 min={min(warm_lat):.1f}ms p50={statistics.median(warm_lat):.1f}ms max={max(warm_lat):.1f}ms")

# 5. Scrape GET /metrics
with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as r:
    metrics_text = r.read().decode()

wanted = [
    "turbofish_s3_class_a_lists",
    "turbofish_s3_class_a_puts",
    "turbofish_s3_class_b_gets",
    "turbofish_nvme_hits",
    "turbofish_nvme_misses",
]
print("[metrics]")
for line in metrics_text.splitlines():
    if line.startswith("#") or not line.strip():
        continue
    name = line.split()[0].split("{")[0]
    if name in wanted:
        print(f"  {line}")

# 6a. copy_from -> delete_by_filter
cf_resp, _, cf_ms = request_json(f"{branch_base}/copy_from", {"source": ns})
assert cf_resp.get("ok") is True, f"copy_from failed: {cf_resp}"
print(f"[copy_from] ok ({cf_ms:.1f}ms): {cf_resp}")

del_resp, _, del_ms = request_json(f"{branch_base}/delete_by_filter", {"filter": {"category": "odd"}})
deleted = del_resp.get("deleted")
assert deleted == 1000, f"expected deleted=1000, got {del_resp}"
print(f"[delete_by_filter] ok ({del_ms:.1f}ms): {del_resp}")
PY

echo "[cold_restart] stopping serve.exe..."
stop_serve
echo "[cold_restart] restarting serve.exe..."
start_serve "$LOG_DIR/serve_2.log"

python3 - "$PORT" "$NS" "$BRANCH_NS" <<'PY'
import json
import sys
import time
import urllib.error
import urllib.request

port = int(sys.argv[1])
ns = sys.argv[2]
branch_ns = sys.argv[3]


def post(ns_name, action, payload):
    url = f"http://127.0.0.1:{port}/v1/namespaces/{ns_name}/{action}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"content-type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(r.read().decode()), (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        raise RuntimeError(f"POST {url} HTTP {e.code}: {body}") from e


agg_branch, dt_b = post(branch_ns, "aggregate", {"consistency": "strong"})
assert agg_branch.get("total") == 1000, f"expected branch total=1000 after cold restart, got {agg_branch}"
print(f"[cold_restart aggregate branch] ok ({dt_b:.1f}ms): {agg_branch}")

agg_src, dt_s = post(ns, "aggregate", {"consistency": "strong"})
assert agg_src.get("total") == 2000, f"expected source total=2000 after cold restart, got {agg_src}"
print(f"[cold_restart aggregate source] ok ({dt_s:.1f}ms): {agg_src}")
PY

echo "BENCH_R2_SCALED: PASS"
