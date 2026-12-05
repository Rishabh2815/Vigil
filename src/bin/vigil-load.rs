//! Closed-loop HTTP load generator for Vigil.
//!
//!   vigil-load --addr 127.0.0.1:8080 --conns 16 --batch 500 --series 2000 --secs 10 [--readers 2] [--json]
//!
//! Each connection is a keep-alive writer that owns a disjoint slice of series
//! and walks a strictly-increasing 1 ms timestamp per series. On HTTP 429 it
//! sleeps briefly and retries the *same* batch (safe: writes are idempotent).
//! Latency is measured per successful attempt, client-side, so it includes
//! the loopback network stack and the load generator's own CPU time (on a
//! single-core host the generator and server compete for the same core).

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Args {
    addr: String,
    conns: usize,
    batch: usize,
    series: usize,
    secs: u64,
    readers: usize,
}

fn parse_args() -> Args {
    let mut a = Args { addr: "127.0.0.1:8080".into(), conns: 16, batch: 500, series: 2000, secs: 10, readers: 0 };
    let v: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < v.len() {
        let next = |i: usize| v.get(i + 1).cloned().unwrap_or_else(|| panic!("missing value for {}", v[i]));
        match v[i].as_str() {
            "--addr" => a.addr = next(i),
            "--conns" => a.conns = next(i).parse().unwrap(),
            "--batch" => a.batch = next(i).parse().unwrap(),
            "--series" => a.series = next(i).parse().unwrap(),
            "--secs" => a.secs = next(i).parse().unwrap(),
            "--readers" => a.readers = next(i).parse().unwrap(),
            "--json" => {
                i += 1;
                continue;
            }
            x => panic!("unknown arg {x}"),
        }
        i += 2;
    }
    a
}

struct Http {
    s: TcpStream,
    buf: Vec<u8>,
}

impl Http {
    async fn connect(addr: &str) -> Http {
        let s = TcpStream::connect(addr).await.expect("connect");
        s.set_nodelay(true).ok();
        Http { s, buf: Vec::with_capacity(8192) }
    }

    /// Returns (status, body).
    async fn call(&mut self, method: &str, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: v\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        self.s.write_all(head.as_bytes()).await?;
        if !body.is_empty() {
            self.s.write_all(body).await?;
        }
        self.buf.clear();
        let mut tmp = [0u8; 16384];
        let hdr_end = loop {
            if let Some(p) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break p + 4;
            }
            let n = self.s.read(&mut tmp).await?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            self.buf.extend_from_slice(&tmp[..n]);
        };
        let head = String::from_utf8_lossy(&self.buf[..hdr_end]).to_lowercase();
        let status: u16 = head.split_whitespace().nth(1).and_then(|x| x.parse().ok()).unwrap_or(0);
        let clen: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length:").map(|v| v.trim().parse().unwrap_or(0)))
            .unwrap_or(0);
        while self.buf.len() < hdr_end + clen {
            let n = self.s.read(&mut tmp).await?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            self.buf.extend_from_slice(&tmp[..n]);
        }
        Ok((status, self.buf[hdr_end..hdr_end + clen].to_vec()))
    }
}

#[derive(Default)]
struct Counters {
    ok: AtomicU64,
    r429: AtomicU64,
    other: AtomicU64,
    points: AtomicU64,
    dup: AtomicU64,
}

fn pct(v: &[u32], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)] as f64 / 1000.0
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let a = Arc::new(parse_args());
    let json_out = std::env::args().any(|x| x == "--json");
    let cnt = Arc::new(Counters::default());
    let base =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64 - 7_200_000;
    let deadline = Instant::now() + Duration::from_secs(a.secs);
    let start = Instant::now();

    let mut writers = Vec::new();
    for c in 0..a.conns {
        let (a, cnt) = (a.clone(), cnt.clone());
        writers.push(tokio::spawn(async move {
            let mine: Vec<usize> = (0..a.series).filter(|s| s % a.conns == c).collect();
            if mine.is_empty() {
                return Vec::new();
            }
            let mut next_k = vec![0i64; mine.len()];
            let mut http = Http::connect(&a.addr).await;
            let mut lat: Vec<u32> = Vec::new();
            let mut cursor = 0usize;
            while Instant::now() < deadline {
                // build one batch; a 429 retry re-sends identical points
                let save_cursor = cursor;
                let save_k = next_k.clone();
                let mut body = String::with_capacity(a.batch * 40);
                for _ in 0..a.batch {
                    let si = cursor % mine.len();
                    let ts = base + next_k[si];
                    next_k[si] += 1;
                    let v = (next_k[si] as f64 * 0.01).sin() * 10.0 + 50.0 + (mine[si] % 7) as f64;
                    use std::fmt::Write;
                    let _ = writeln!(body, "load.s{} {} {:.4}", mine[si], ts, v);
                    cursor += 1;
                }
                loop {
                    let t = Instant::now();
                    match http.call("POST", "/api/v1/write", body.as_bytes()).await {
                        Ok((200, resp)) => {
                            lat.push(t.elapsed().as_micros() as u32);
                            cnt.ok.fetch_add(1, Relaxed);
                            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&resp) {
                                cnt.points.fetch_add(v["accepted"].as_u64().unwrap_or(0), Relaxed);
                                cnt.dup.fetch_add(v["out_of_order"].as_u64().unwrap_or(0), Relaxed);
                            }
                            break;
                        }
                        Ok((429, _)) => {
                            cnt.r429.fetch_add(1, Relaxed);
                            // partial acceptance is possible; the retry is idempotent
                            tokio::time::sleep(Duration::from_millis(2)).await;
                            if Instant::now() >= deadline {
                                break;
                            }
                        }
                        Ok(_) | Err(_) => {
                            cnt.other.fetch_add(1, Relaxed);
                            cursor = save_cursor;
                            next_k = save_k;
                            http = Http::connect(&a.addr).await;
                            break;
                        }
                    }
                }
            }
            lat
        }));
    }

    let mut readers = Vec::new();
    for r in 0..a.readers {
        let a = a.clone();
        readers.push(tokio::spawn(async move {
            let mut http = Http::connect(&a.addr).await;
            let mut lat: Vec<u32> = Vec::new();
            let mut i = r;
            while Instant::now() < deadline {
                let path = format!("/api/v1/query?series=load.s{}&limit=200", i % a.series.max(1));
                let t = Instant::now();
                if let Ok((200, _)) = http.call("GET", &path, b"").await {
                    lat.push(t.elapsed().as_micros() as u32);
                }
                i += 7;
            }
            lat
        }));
    }

    let mut wl: Vec<u32> = Vec::new();
    for w in writers {
        wl.extend(w.await.unwrap());
    }
    let mut rl: Vec<u32> = Vec::new();
    for r in readers {
        rl.extend(r.await.unwrap());
    }
    let el = start.elapsed().as_secs_f64();
    wl.sort();
    rl.sort();
    let pts = cnt.points.load(Relaxed);
    let (ok, r429, other, dup) =
        (cnt.ok.load(Relaxed), cnt.r429.load(Relaxed), cnt.other.load(Relaxed), cnt.dup.load(Relaxed));

    if json_out {
        println!(
            "{}",
            serde_json::json!({
                "conns": a.conns, "batch": a.batch, "series": a.series, "secs": el,
                "write_requests_ok": ok, "points_accepted": pts, "points_per_sec": pts as f64 / el,
                "http_429": r429, "errors": other, "duplicates_seen": dup,
                "write_ms": { "p50": pct(&wl, 0.5), "p90": pct(&wl, 0.9), "p99": pct(&wl, 0.99), "p999": pct(&wl, 0.999), "max": pct(&wl, 1.0) },
                "read_ms": { "n": rl.len(), "p50": pct(&rl, 0.5), "p99": pct(&rl, 0.99) },
            })
        );
    } else {
        println!(
            "duration            {el:.1}s   conns={} batch={} series={} readers={}",
            a.conns, a.batch, a.series, a.readers
        );
        println!("write requests ok   {ok}   (429 retried: {r429}, errors: {other}, duplicates seen: {dup})");
        println!("points accepted     {pts}   = {:.0} points/s   ({:.0} req/s)", pts as f64 / el, ok as f64 / el);
        println!(
            "write latency (ms)  p50={:.2} p90={:.2} p99={:.2} p99.9={:.2} max={:.2}",
            pct(&wl, 0.5),
            pct(&wl, 0.9),
            pct(&wl, 0.99),
            pct(&wl, 0.999),
            pct(&wl, 1.0)
        );
        if a.readers > 0 {
            println!("read latency (ms)   n={} p50={:.2} p99={:.2}", rl.len(), pct(&rl, 0.5), pct(&rl, 0.99));
        }
    }
}
