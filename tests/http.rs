mod common;
use common::*;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use vigil::engine::now_ms;
use vigil::{Config, Engine};

async fn start(f: impl FnOnce(&mut Config)) -> (Arc<Engine>, SocketAddr) {
    let dir = tmpdir("http");
    let mut c = cfg(&dir);
    f(&mut c);
    let eng = Engine::open(c).unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let app = vigil::http::router(eng.clone());
    tokio::spawn(async move {
        axum::serve(l, app).await.unwrap();
    });
    (eng, addr)
}

struct Resp {
    status: u16,
    headers: String,
    body: String,
}

async fn req(addr: SocketAddr, method: &str, path: &str, ctype: Option<&str>, body: &[u8]) -> Resp {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut head =
        format!("{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: {}\r\n", body.len());
    if let Some(c) = ctype {
        head.push_str(&format!("Content-Type: {c}\r\n"));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    // the server may reply (e.g. 413) and close before reading the whole body
    let _ = s.write_all(body).await;
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf).await;
    let text = String::from_utf8_lossy(&buf).to_string();
    let (h, b) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = h.split_whitespace().nth(1).and_then(|x| x.parse().ok()).unwrap_or(0);
    Resp { status, headers: h.to_lowercase(), body: b.to_string() }
}

fn json(r: &Resp) -> serde_json::Value {
    serde_json::from_str(&r.body).unwrap_or_else(|e| panic!("not json ({e}): {:?}", r.body))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_text_and_json_then_query() {
    let (_e, a) = start(|_| {}).await;
    let t0 = base_ts();
    let text: String = (0..10).map(|i| format!("web.rps {} {}\n", t0 + i * 1000, i)).collect();
    let r = req(a, "POST", "/api/v1/write", Some("text/plain"), text.as_bytes()).await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(json(&r)["accepted"], 10);
    let body = format!(r#"{{"points":[{{"s":"web.rps","t":{},"v":99.5}}]}}"#, t0 + 10_000);
    let r = req(a, "POST", "/api/v1/write", Some("application/json"), body.as_bytes()).await;
    assert_eq!(r.status, 200, "{}", r.body);
    let r = req(a, "GET", "/api/v1/query?series=web.rps", None, b"").await;
    assert_eq!(r.status, 200);
    let pts = json(&r)["points"].as_array().unwrap().clone();
    assert_eq!(pts.len(), 11);
    assert_eq!(pts[10][1], 99.5);
    let r = req(a, "GET", "/api/v1/series", None, b"").await;
    assert!(r.body.contains("web.rps"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversize_body_is_413_and_server_survives() {
    let (_e, a) = start(|c| c.max_body_bytes = 1024).await;
    let big = vec![b'a'; 64 * 1024];
    let r = req(a, "POST", "/api/v1/write", Some("text/plain"), &big).await;
    assert_eq!(r.status, 413);
    assert_eq!(req(a, "GET", "/healthz", None, b"").await.status, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn too_many_points_is_413() {
    let (_e, a) = start(|c| c.max_points_per_request = 10).await;
    let t0 = base_ts();
    let text: String = (0..11).map(|i| format!("s {} 1\n", t0 + i * 1000)).collect();
    assert_eq!(req(a, "POST", "/api/v1/write", None, text.as_bytes()).await.status, 413);
    let pts: Vec<String> = (0..11).map(|i| format!(r#"{{"s":"s","t":{},"v":1}}"#, t0 + i * 1000)).collect();
    let j = format!(r#"{{"points":[{}]}}"#, pts.join(","));
    assert_eq!(req(a, "POST", "/api/v1/write", Some("application/json"), j.as_bytes()).await.status, 413);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_requests_are_400_never_500() {
    let (_e, a) = start(|_| {}).await;
    let cases: Vec<(&str, Option<&str>, Vec<u8>)> = vec![
        ("garbage", None, b"garbage".to_vec()),
        ("two fields", None, b"a 1\n".to_vec()),
        ("bad ts", None, b"a x 1\n".to_vec()),
        ("bad val", None, b"a 1 x\n".to_vec()),
        ("four fields", None, b"a 1 2 3\n".to_vec()),
        ("invalid utf8", None, vec![0xff, 0xfe, 0xfd, b' ', b'1', b' ', b'2']),
        ("empty", None, vec![]),
        ("only comments", None, b"# nothing\n\n".to_vec()),
        ("bad json", Some("application/json"), b"{not json".to_vec()),
        ("json wrong types", Some("application/json"), br#"{"points":[{"s":1,"t":"x","v":null}]}"#.to_vec()),
        ("json no points", Some("application/json"), b"{}".to_vec()),
        ("json deep nesting", Some("application/json"), {
            let mut v = vec![b'['; 5000];
            v.extend(vec![b']'; 5000]);
            v
        }),
        ("ts overflow", None, b"a 99999999999999999999 1\n".to_vec()),
        ("1e999", None, b"a 1 1e999\n".to_vec()),
    ];
    for (name, ct, body) in cases {
        let r = req(a, "POST", "/api/v1/write", ct, &body).await;
        assert!(r.status == 400, "case {name:?} => {} {}", r.status, r.body);
    }
    assert_eq!(req(a, "GET", "/api/v1/write", None, b"").await.status, 405);
    assert_eq!(req(a, "GET", "/nope", None, b"").await.status, 404);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_finite_values_never_reach_the_engine() {
    let (e, a) = start(|_| {}).await;
    let t0 = base_ts();
    let text = format!("s {} NaN\ns {} inf\ns {} -inf\n", t0, t0 + 1, t0 + 2);
    let r = req(a, "POST", "/api/v1/write", None, text.as_bytes()).await;
    assert_eq!(r.status, 400);
    assert_eq!(json(&r)["invalid"], 3);
    let text = format!("s {} 1.0\ns {} NaN\n", t0 + 3, t0 + 4);
    let r = req(a, "POST", "/api/v1/write", None, text.as_bytes()).await;
    assert_eq!(r.status, 200);
    assert_eq!((json(&r)["accepted"].as_u64(), json(&r)["invalid"].as_u64()), (Some(1), Some(1)));
    assert!(e.metrics.rej_invalid.get() >= 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_series_names_are_rejected() {
    let (e, a) = start(|_| {}).await;
    let t0 = base_ts();
    let long = "x".repeat(201);
    let names = ["a b", "a\nb", "a\"b", "<script>alert(1)</script>", "é", "", "a{b=\"c\"}", "a\u{0}b", long.as_str()];
    let pts: Vec<String> =
        names.iter().map(|n| format!(r#"{{"s":{},"t":{},"v":1}}"#, serde_json::to_string(n).unwrap(), t0)).collect();
    let j = format!(r#"{{"points":[{}]}}"#, pts.join(","));
    let r = req(a, "POST", "/api/v1/write", Some("application/json"), j.as_bytes()).await;
    assert_eq!(r.status, 400, "{}", r.body);
    assert_eq!(json(&r)["invalid"].as_u64(), Some(names.len() as u64));
    assert_eq!(e.metrics.series.get(), 0);
    // 200 bytes is the limit and is fine; path-ish names are inert strings (never used as paths)
    let ok = "y".repeat(200);
    let text = format!("{ok} {t0} 1\n../../etc/passwd {t0} 1\n");
    let r = req(a, "POST", "/api/v1/write", None, text.as_bytes()).await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(json(&r)["accepted"], 2);
    // exposition must stay parseable even after hostile names were attempted
    let m = req(a, "GET", "/metrics", None, b"").await;
    assert!(!m.body.contains("<script>"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn far_future_timestamp_cannot_lock_out_a_series() {
    let (_e, a) = start(|_| {}).await;
    let ten_days = now_ms() + 10 * 86_400_000;
    let r = req(a, "POST", "/api/v1/write", None, format!("victim {ten_days} 1\n").as_bytes()).await;
    assert_eq!(r.status, 400);
    let r = req(a, "POST", "/api/v1/write", None, format!("victim {} 1\n", now_ms() - 1000).as_bytes()).await;
    assert_eq!(r.status, 200, "series must still accept real data: {}", r.body);
    assert_eq!(json(&r)["accepted"], 1);
    // negative timestamps are invalid too
    assert_eq!(req(a, "POST", "/api/v1/write", None, b"victim -5 1\n").await.status, 400);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cardinality_bomb_over_http() {
    let (e, a) = start(|c| c.max_series = 4).await;
    let t0 = base_ts();
    let text: String = (0..500).map(|i| format!("bomb.{i} {t0} 1\n")).collect();
    let r = req(a, "POST", "/api/v1/write", None, text.as_bytes()).await;
    assert_eq!(r.status, 200);
    let j = json(&r);
    assert_eq!(j["accepted"], 4);
    assert_eq!(j["cardinality"], 496);
    assert_eq!(e.metrics.series.get(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_edge_cases() {
    let (_e, a) = start(|_| {}).await;
    let t0 = base_ts();
    req(a, "POST", "/api/v1/write", None, format!("q {t0} 1\nq {} 2\n", t0 + 1000).as_bytes()).await;
    let r = req(a, "GET", "/api/v1/query?series=nope", None, b"").await;
    assert_eq!((r.status, json(&r)["points"].as_array().unwrap().len()), (200, 0));
    assert_eq!(req(a, "GET", "/api/v1/query", None, b"").await.status, 400);
    assert_eq!(req(a, "GET", "/api/v1/query?series=q&limit=abc", None, b"").await.status, 400);
    let r = req(a, "GET", &format!("/api/v1/query?series=q&from={}&to={}", t0 + 5000, t0), None, b"").await;
    assert_eq!(json(&r)["points"].as_array().unwrap().len(), 0, "from>to must be empty, not an error");
    let r = req(a, "GET", "/api/v1/query?series=q&limit=0", None, b"").await;
    assert_eq!(json(&r)["points"].as_array().unwrap().len(), 1, "limit clamps to >=1");
    let r = req(a, "GET", "/api/v1/query?series=q&limit=999999999999", None, b"").await;
    assert_eq!(json(&r)["points"].as_array().unwrap().len(), 2);
    // hostile series in query string
    let r = req(a, "GET", "/api/v1/query?series=a%00b%22%0A", None, b"").await;
    assert_eq!(r.status, 200);
    let r = req(a, "GET", "/api/v1/anomalies?limit=99999999", None, b"").await;
    assert_eq!(r.status, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_can_opt_in_to_aligned_forecast_history() {
    let (_e, addr) = start(|_| {}).await;
    let t0 = base_ts();
    let body: String = (0..8).map(|i| format!("api.service.host.cpu {} {}\n", t0 + i * 1000, 20 + i)).collect();
    let written = req(addr, "POST", "/api/v1/write", None, body.as_bytes()).await;
    assert_eq!(written.status, 200, "{}", written.body);

    let plain = req(addr, "GET", "/api/v1/query?series=api.service.host.cpu", None, b"").await;
    assert_eq!(plain.status, 200);
    assert!(json(&plain).get("forecast").is_none(), "legacy response stays unchanged");

    let with_forecast = req(
        addr,
        "GET",
        "/api/v1/query?series=api.service.host.cpu&include_forecast=true",
        None,
        b"",
    )
    .await;
    assert_eq!(with_forecast.status, 200, "{}", with_forecast.body);
    let response = json(&with_forecast);
    assert_eq!(response["points"].as_array().unwrap().len(), 8);
    let forecast = response["forecast"].as_array().unwrap();
    assert_eq!(forecast.len(), 8, "forecast slots must align with points");
    assert_eq!(forecast[0], serde_json::Value::Null, "first forecast is unavailable");
    assert_eq!(forecast[1]["ts"], t0 + 1000);
    assert!(forecast[1]["expected"].as_f64().unwrap().is_finite());
    assert!(forecast[1]["sigma"].as_f64().unwrap().is_finite());

    let stats = req(addr, "GET", "/metrics", None, b"").await;
    assert!(stats.body.contains("vigil_forecast_history_samples 7"));
    assert!(stats.body.contains("vigil_forecast_history_payload_bytes 168"));
    assert!(stats.body.contains("vigil_forecast_history_capacity_bytes 3072"));

    let more: String = (8..180).map(|i| format!("api.service.host.cpu {} {}\n", t0 + i * 1000, 20 + i)).collect();
    let written = req(addr, "POST", "/api/v1/write", None, more.as_bytes()).await;
    assert_eq!(written.status, 200, "{}", written.body);
    let stats = req(addr, "GET", "/metrics", None, b"").await;
    assert!(stats.body.contains("vigil_forecast_history_samples 128"));
    assert!(stats.body.contains("vigil_forecast_history_payload_bytes 3072"));
    assert!(stats.body.contains("vigil_forecast_history_capacity_bytes 3072"));
    let bounded = req(
        addr,
        "GET",
        "/api/v1/query?series=api.service.host.cpu&include_forecast=true",
        None,
        b"",
    )
    .await;
    let rows = json(&bounded)["forecast"].as_array().unwrap().clone();
    assert_eq!(rows.len(), 180);
    assert_eq!(rows.iter().filter(|row| !row.is_null()).count(), 128);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_exposition_is_well_formed() {
    let (_e, a) = start(|_| {}).await;
    req(a, "POST", "/api/v1/write", None, format!("m {} 1\n", base_ts()).as_bytes()).await;
    let r = req(a, "GET", "/metrics", None, b"").await;
    assert_eq!(r.status, 200);
    assert!(r.headers.contains("text/plain"));
    for want in [
        "vigil_points_accepted_total 1",
        "vigil_write_seconds_count 1",
        "vigil_queue_depth{shard=\"0\"}",
        "vigil_points_rejected_total{reason=\"out_of_order\"}",
        "vigil_alerts_total{kind=\"spike\"}",
        "vigil_wal_fsyncs_total",
        "vigil_fsync_seconds_bucket{le=\"+Inf\"}",
    ] {
        assert!(r.body.contains(want), "missing {want}");
    }
    for line in r.body.lines().filter(|l| !l.starts_with('#') && !l.is_empty()) {
        let (name, val) = line.rsplit_once(' ').unwrap_or_else(|| panic!("bad line {line:?}"));
        assert!(val.parse::<f64>().is_ok(), "bad value in {line:?}");
        assert!(name.chars().next().unwrap().is_ascii_lowercase(), "{line:?}");
        assert_eq!(name.matches('{').count(), name.matches('}').count(), "{line:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_endpoints() {
    let (e, a) = start(|_| {}).await;
    assert_eq!(req(a, "GET", "/healthz", None, b"").await.status, 200);
    assert_eq!(req(a, "GET", "/readyz", None, b"").await.status, 200);
    let r = req(a, "GET", "/", None, b"").await;
    assert_eq!(r.status, 200);
    e.shutdown();
    assert_eq!(req(a, "GET", "/readyz", None, b"").await.status, 503);
    assert_eq!(req(a, "GET", "/healthz", None, b"").await.status, 200, "liveness must not flap with readiness");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_connections_do_not_starve_real_traffic() {
    let (_e, a) = start(|_| {}).await;
    let mut idle = Vec::new();
    for _ in 0..300 {
        idle.push(TcpStream::connect(a).await.unwrap()); // connect, send nothing (slowloris-ish)
    }
    // a half-sent request must not block others either
    let mut half = TcpStream::connect(a).await.unwrap();
    half.write_all(b"POST /api/v1/write HTTP/1.1\r\nContent-Length: 100\r\n\r\nabc").await.unwrap();
    let t = Instant::now();
    let r = req(a, "POST", "/api/v1/write", None, format!("live {} 1\n", base_ts()).as_bytes()).await;
    assert_eq!(r.status, 200);
    assert!(t.elapsed() < Duration::from_secs(2));
    drop(idle);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inflight_limiter_sheds_with_503_and_recovers() {
    let dir = tmpdir("inflight");
    let eng = Engine::open(cfg(&dir)).unwrap();
    let st = vigil::http::AppState { engine: eng.clone(), sem: Arc::new(tokio::sync::Semaphore::new(1)) };
    let p = vigil::http::admit(&st).unwrap_or_else(|_| panic!("first admit"));
    let rej = vigil::http::admit(&st).err().expect("second must be shed");
    assert_eq!(rej.status(), 503);
    assert!(rej.headers().contains_key("retry-after"));
    assert_eq!(eng.metrics.inflight.get(), 1);
    drop(p);
    assert_eq!(eng.metrics.inflight.get(), 0, "inflight gauge must return to zero");
    assert!(vigil::http::admit(&st).is_ok());
    assert_eq!(eng.metrics.rejected_overload.get(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturation_yields_429_with_retry_after_and_no_5xx() {
    let (e, a) = start(|c| {
        c.shards = 1;
        c.queue_cap = 1;
    })
    .await;
    let t0 = base_ts();
    let mut saw_429 = false;
    for round in 0..6 {
        let mut hs = vec![];
        for w in 0..60 {
            let text: String = (0..2000).map(|i| format!("sat{w}.r{round} {} {}\n", t0 + i * 1000, i)).collect();
            hs.push(tokio::spawn(async move { req(a, "POST", "/api/v1/write", None, text.as_bytes()).await }));
        }
        for h in hs {
            let r = h.await.unwrap();
            assert!(r.status == 200 || r.status == 429, "unexpected {} {}", r.status, r.body);
            if r.status == 429 {
                saw_429 = true;
                assert!(r.headers.contains("retry-after"));
            }
        }
        if saw_429 {
            break;
        }
    }
    assert!(saw_429, "never saturated");
    assert_eq!(e.metrics.write_5xx.get(), 0);
    assert!(e.metrics.write_429.get() >= 1);
}
