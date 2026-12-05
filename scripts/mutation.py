#!/usr/bin/env python3
# Mutation check: inject one deliberate bug at a time, run the relevant tests, require them to FAIL.
# usage: python3 scripts/mutation.py 1 2 3 ...   (ids index MUTANTS below)
import os; os.makedirs("/tmp/vigil-mut", exist_ok=True)
import subprocess, sys, shutil, json
MUTANTS = [
 ("M1 WAL: skip CRC verification", "src/wal.rs", "let ok = crc32fast::hash(&payload) == crc;", "let ok = true;", ["--lib","wal::"]),
 ("M2 WAL: treat mid-log corruption as torn tail", "src/wal.rs", "if is_last || allow_truncate {\n                        break; // torn tail (or operator accepted loss)", "if true {\n                        break; // torn tail (or operator accepted loss)", ["--lib","wal::"]),
 ("M3 engine: drop future-timestamp guard", "src/engine.rs", "if p.ts > now.saturating_add(self.cfg.max_future_skew_ms) {", "if false {", ["--test","http"]),
 ("M4 engine: allow duplicate timestamps (<= -> <)", "src/engine.rs", "if s.has_points && ts <= s.last_ts {", "if s.has_points && ts < s.last_ts {", ["--test","engine"]),
 ("M5 engine: no fail-stop after WAL error", "src/engine.rs", "        if !self.failed {\n            self.failed = true;", "        if false {\n            self.failed = true;", ["--test","failstop"]),
 ("M6 http: remove body size limit", "src/http.rs", ".layer(DefaultBodyLimit::max(body_limit))", ".layer(DefaultBodyLimit::disable())", ["--test","http"]),
 ("M7 gorilla: corrupt XOR window reuse rule", "src/gorilla.rs", "if self.lead != NO_WINDOW && lead >= self.lead && trail >= self.trail {", "if self.lead != NO_WINDOW && lead >= self.lead {", ["--lib","gorilla::"]),
 ("M8 engine: no shard-count pin", "src/engine.rs", "if n != cfg.shards {", "if false {", ["--test","engine"]),
 ("M9 engine: no cardinality cap", "src/engine.rs", "if self.series.len() >= self.series_cap {", "if false {", ["--test","engine"]),
 ("M10 detector: no winsorisation (spike poisons baseline)", "src/detect.rs", "let ec = if warm { e.clamp(-clip, clip) } else { e };", "let ec = e;", ["--lib","detect::"]),
 ("M11 engine: replay re-emits alerts", "src/engine.rs", "if verdict.alert && !replay {", "if verdict.alert {", ["--test","engine"]),
 ("M12 engine: retention never trims", "src/engine.rs", "while s.sealed.len() > self.cfg.retain_chunks {", "while false {", ["--test","engine"]),
]
sel = [int(x) for x in sys.argv[1:]]
res = {}
for i in sel:
    name, f, old, new, args = MUTANTS[i-1]
    src = open(f).read()
    if old not in src:
        print(f"{name}: PATTERN NOT FOUND"); continue
    shutil.copy(f, f"/tmp/vigil-mut/{i}.bak")
    open(f, "w").write(src.replace(old, new, 1))
    try:
        p = subprocess.run(["cargo","test"]+args, capture_output=True, text=True, timeout=250)
        out = p.stdout + p.stderr
        failed = [l.split()[1] for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]
        status = "KILLED" if (p.returncode != 0) else "SURVIVED"
        if p.returncode != 0 and not failed and "error" in out:
            status = "COMPILE-ERROR"
        print(f"{name}: {status}  {failed[:3]}")
    except subprocess.TimeoutExpired:
        print(f"{name}: KILLED (timeout/hang)")
    finally:
        shutil.copy(f"/tmp/vigil-mut/{i}.bak", f)
