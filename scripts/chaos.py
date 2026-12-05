#!/usr/bin/env python3
"""Crash-loop test against the real release binary.

A writer streams strictly-increasing points; the server is SIGKILLed at random
moments (including mid-request); after every restart we assert:
  1. every point that was ACKNOWLEDGED (HTTP 200) is present,
  2. the stored series is a hole-free contiguous run (no gaps, no reordering),
  3. retrying the in-flight batch after a crash is idempotent (no duplicates).
Note: SIGKILL tests *process* crash safety. It cannot test power loss
(the page cache survives a process kill), see docs/THREAT_MODEL.md.
"""
import json, os, random, signal, subprocess, sys, tempfile, time, urllib.request, urllib.error, shutil

BIN = os.environ.get("BIN", "./target/release/vigil")
ADDR = "127.0.0.1:18082"
CYCLES = int(os.environ.get("CYCLES", "40"))
FSYNC = os.environ.get("FSYNC", "always")
BATCH = 20
data = tempfile.mkdtemp(prefix="vigil-chaos.")
env = dict(os.environ, VIGIL_ADDR=ADDR, VIGIL_DATA_DIR=data, VIGIL_FSYNC=FSYNC, VIGIL_RETAIN_CHUNKS="100000", VIGIL_SELF_MONITOR="false")
base = int(time.time() * 1000) - 7_200_000
rnd = random.Random(int(os.environ.get("SEED", "42")))

def start():
    p = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            urllib.request.urlopen(f"http://{ADDR}/readyz", timeout=0.5).read(); return p
        except Exception: time.sleep(0.05)
    raise SystemExit("server failed to start")

def post(lines):
    r = urllib.request.Request(f"http://{ADDR}/api/v1/write", data="".join(lines).encode(), headers={"Content-Type": "text/plain"})
    return json.loads(urllib.request.urlopen(r, timeout=5).read())

def stored(lo=0):
    d = json.loads(urllib.request.urlopen(f"http://{ADDR}/api/v1/query?series=chaos.s&from={base+lo}&limit=100000", timeout=10).read())
    return [p[0] for p in d["points"]]

import threading
next_k = 0      # next sequence number to send
acked = 0       # all k < acked were acknowledged
kills = 0; dup_rejects = 0; inflight_hits = 0
p = start()

def arm():
    # SIGKILL from another thread, at a random instant: lands mid-request, mid-fsync, anywhere
    t = threading.Timer(rnd.uniform(0.05, 0.4), lambda pr=p: pr.send_signal(signal.SIGKILL)); t.daemon = True; t.start()
arm()
while kills < CYCLES:
    sent_through = next_k + BATCH
    try:
        lines = [f"chaos.s {base + k} {k}\n" for k in range(next_k, sent_through)]
        res = post(lines)
        if res["accepted"] + res["out_of_order"] == BATCH:
            dup_rejects += res["out_of_order"]
            next_k = sent_through; acked = next_k
    except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
        # killed mid-request: this batch is UN-acked (it may or may not be durable)
        p.wait(); kills += 1; inflight_hits += 1
        p = start()
        lo = max(0, acked - 60000)
        ts = stored(lo)
        want = [base + k for k in range(lo, acked)]
        have = set(ts)
        missing = [t for t in want if t not in have]
        holes = any(b - a != 1 for a, b in zip(ts, ts[1:]))
        if missing or holes or ts != sorted(ts) or len(ts) != len(set(ts)):
            print(f"FAIL after kill #{kills}: acked={acked} stored={len(ts)} missing={len(missing)} holes={holes}")
            p.kill(); shutil.rmtree(data); sys.exit(1)
        print(f"kill #{kills:2d}: acked={acked:6d} stored={len(ts):6d} (window verified; {len(ts)-(acked-lo)} un-acked-but-durable)  ok")
        arm()
        continue
p.send_signal(signal.SIGTERM); p.wait()
shutil.rmtree(data)
print(f"PASS: {kills} SIGKILLs landing mid-request, {acked} acknowledged points all present, no holes/duplicates/reordering; {dup_rejects} duplicate points from post-crash retries were rejected idempotently (fsync={FSYNC})")
