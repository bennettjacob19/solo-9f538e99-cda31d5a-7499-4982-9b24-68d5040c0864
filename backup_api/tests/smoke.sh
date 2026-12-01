#!/bin/sh
# 端到端冒烟脚本：在 api 容器内执行（apk add --no-cache curl 已在镜像里）
# 用法：docker compose exec api sh tests/smoke.sh
set -eu

BASE="${BASE:-http://localhost:8000}"
say() { printf '\n=== %s ===\n' "$1"; }

say "1. 健康检查"
curl -fsS "$BASE/health"

say "2. 只追加写入：提交成功才返回批次回执"
RECEIPT=$(curl -fsS -X POST "$BASE/demo/business-write" \
  -H 'Content-Type: application/json' \
  -d '{"orders": 3, "details_per_order": 50}')
echo "$RECEIPT" | python -m json.tool
XID=$(echo "$RECEIPT" | python -c 'import sys,json;print(json.load(sys.stdin)["receipt"]["writer_xid"])')
echo "writer_xid=$XID"

say "3. 发起备份，details 首跑即模拟断线"
JOB=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job_id=$JOB"

say "4. 备份进行中核对 -> 应答 PENDING（待定）"
curl -fsS -X POST "$BASE/jobs/$JOB/verify" \
  -H 'Content-Type: application/json' \
  -d "{\"writer_xid\": $XID}" | python -m json.tool

say "5. 轮询直到 details=FAILED，orders=DONE"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    statuses = {k: v["status"] for k, v in d["tables"].items()}
    print(statuses)
    if statuses["details"] == "FAILED" and statuses["orders"] == "DONE":
        print("窗口剩余秒数:",
              d["tables"]["details"].get("retry_window_left_seconds"))
        break
    time.sleep(0.3)
else:
    raise SystemExit("等不到 details FAILED")
PY

say "6. 此时下载 ZIP 应被拒绝（409）"
curl -s -o /dev/null -w "http_status=%{http_code}\n" "$BASE/jobs/$JOB/download"

say "7. 30 秒窗口内补读 details（沿用原快照）"
curl -fsS -X POST "$BASE/jobs/$JOB/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'
echo

say "8. 轮询直到 SUCCEEDED，按快照核对回执 -> INCLUDED 并下载 ZIP"
python - "$BASE" "$JOB" "$XID" <<'PY'
import json, sys, time, urllib.request
base, job, xid = sys.argv[1], sys.argv[2], int(sys.argv[3])
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        print(json.dumps(d, ensure_ascii=False, indent=2))
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)

req = urllib.request.Request(
    f"{base}/jobs/{job}/verify",
    data=json.dumps({"writer_xid": xid}).encode(),
    headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(req) as r:
    verdict = json.load(r)
print(json.dumps(verdict, ensure_ascii=False, indent=2))
assert verdict["verdict"] == "INCLUDED", verdict
urllib.request.urlretrieve(f"{base}/jobs/{job}/download", "/tmp/backup.zip")
PY
python - <<'PY'
import hashlib, zipfile
with zipfile.ZipFile("/tmp/backup.zip") as zf:
    print("ZIP 内容:", zf.namelist())
    assert sorted(zf.namelist()) == ["details.csv", "orders.csv"]
print("ZIP sha256:", hashlib.sha256(open("/tmp/backup.zip","rb").read()).hexdigest())
PY

say "9. 快照失效场景：新建一单并 kill-snapshot，应整单 FAILED 且无法核对"
JOB2=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
sleep 1
curl -fsS -X POST "$BASE/jobs/$JOB2/kill-snapshot" | python -m json.tool
curl -s -o /dev/null -w "失效后补读 http_status=%{http_code}（预期 409）\n" \
  -X POST "$BASE/jobs/$JOB2/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'
curl -fsS -X POST "$BASE/jobs/$JOB2/verify" \
  -H 'Content-Type: application/json' \
  -d "{\"writer_xid\": $XID}" | python -c 'import sys,json; d=json.load(sys.stdin); assert d["verdict"]=="CANNOT_VERIFY", d; print("verdict=CANNOT_VERIFY OK")'

say "ALL SMOKE CHECKS PASSED"
