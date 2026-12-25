#!/usr/bin/env python3
"""Generate realistic multi-host Vigil telemetry and inject a spike/level shift.

Usage: python scripts/dashboard-demo.py --url http://localhost:8080
Use --steps 180 --interval 0.05 for a short repeatable detector run.
"""
import argparse
import json
import math
import time
import urllib.error
import urllib.request


def post_points(base_url: str, points: list[dict]) -> dict:
    body = json.dumps({"points": points}, separators=(",", ":")).encode()
    request = urllib.request.Request(
        base_url.rstrip("/") + "/api/v1/write",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            result = json.loads(response.read())
            if response.status != 200 or result.get("backpressured", 0):
                raise RuntimeError(f"write not fully accepted: HTTP {response.status}, {result}")
            return result
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Cannot reach Vigil at {base_url}: {exc}") from exc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8080", help="Vigil base URL")
    parser.add_argument("--steps", type=int, default=180, help="number of samples to send")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between sample batches")
    parser.add_argument("--spike-at", type=int, default=100, help="step for the latency spike")
    parser.add_argument("--shift-at", type=int, default=125, help="step where node-c CPU shifts")
    args = parser.parse_args()
    if args.steps < 80 or args.interval <= 0:
        parser.error("steps must be >= 80 (detector warmup) and interval must be positive")

    hosts = ("node-a", "node-b", "node-c")
    print(f"Writing live telemetry to {args.url}; Ctrl+C stops the generator.")
    print("Metrics: prod.api.<host>.cpu_percent, memory_percent, latency_ms, error_rate_percent")
    print(f"Injected: node-b latency spike at step {args.spike_at}; node-c CPU level shift at step {args.shift_at}.")
    accepted = 0
    began = time.monotonic()
    try:
        for step in range(args.steps):
            ts = int(time.time() * 1000)
            batch = []
            for host_index, host in enumerate(hosts):
                phase = step / 8 + host_index * 0.6
                values = {
                    "cpu_percent": 37 + 5 * math.sin(phase) + host_index * 2,
                    "memory_percent": 62 + 1.8 * math.sin(step / 85 + host_index),
                    "latency_ms": 92 + 10 * math.sin(step / 7 + host_index * 0.4),
                    "error_rate_percent": 0.12 + 0.025 * math.sin(step / 9 + host_index),
                }
                if host == "node-b" and step == args.spike_at:
                    values["latency_ms"] = 420.0
                if host == "node-c" and step >= args.shift_at:
                    values["cpu_percent"] += 25.0
                for metric, value in values.items():
                    batch.append({
                        "s": f"prod.api.{host}.{metric}",
                        "t": ts,
                        "v": round(value, 4),
                    })
            result = post_points(args.url, batch)
            accepted += result.get("accepted", 0)
            if step % 20 == 0 or step in (args.spike_at, args.shift_at):
                print(f"step={step:03d} accepted={accepted} elapsed={time.monotonic()-began:.1f}s")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("Stopped by operator.")

    try:
        with urllib.request.urlopen(args.url.rstrip("/") + "/api/v1/anomalies?limit=2000", timeout=5) as response:
            alerts = json.loads(response.read()).get("alerts", [])
        relevant = [a for a in alerts if a.get("series", "").startswith("prod.api.")]
        print(f"Generated {accepted} points; {len(relevant)} matching detector events retained.")
        for item in relevant[-12:]:
            print(f"{item['kind']:11s} {item['series']:38s} value={item['value']:.3f} expected={item['expected']:.3f} z={item['z']:.2f}")
    except Exception as exc:  # status summary only; samples were already sent
        print(f"Generated {accepted} points; could not fetch event summary: {exc}")


if __name__ == "__main__":
    main()
