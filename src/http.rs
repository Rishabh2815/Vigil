//! HTTP surface: ingest, query, alerts, health and Prometheus metrics.
//!
//! Abuse controls enforced here (each has a test in `tests/abuse.rs`):
//! body size cap (413), points-per-request cap, strict parsing, in-flight
//! request limiter (503), queue-full load shedding (429 + Retry-After),
//! per-point validation (names, NaN/Inf, future timestamps), idempotent
//! retries (duplicate timestamps are rejected, not double-counted).

use crate::engine::{now_ms, Engine, EngineError, Point};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

pub struct AppState {
    pub engine: Arc<Engine>,
    pub sem: Arc<Semaphore>,
}

pub fn router(engine: Arc<Engine>) -> Router {
    let body_limit = engine.cfg.max_body_bytes;
    let st = Arc::new(AppState { sem: Arc::new(Semaphore::new(engine.cfg.max_inflight_requests)), engine });
    Router::new()
        .route("/", get(index))
        .route("/api/v1/write", post(write))
        .route("/api/v1/query", get(query))
        .route("/api/v1/anomalies", get(anomalies))
        .route("/api/v1/series", get(series))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(middleware::from_fn(cors))
        .with_state(st)
}

async fn cors(req: Request<Body>, next: Next) -> Response {
    let origin = req.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()).map(str::to_owned);
    let allowed = std::env::var("VIGIL_CORS_ORIGIN").ok();
    let is_allowed = origin.as_deref().zip(allowed.as_deref()).is_some_and(|(origin, allowed)| origin == allowed);

    if req.method() == axum::http::Method::OPTIONS && is_allowed {
        let mut response = StatusCode::NO_CONTENT.into_response();
        let headers = response.headers_mut();
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_str(allowed.as_deref().unwrap()).unwrap());
        headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, POST, OPTIONS"));
        headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("content-type"));
        headers.insert(header::VARY, HeaderValue::from_static("Origin"));
        return response;
    }

    let mut response = next.run(req).await;
    if is_allowed {
        if let Some(origin) = origin.as_deref() {
            if let Ok(value) = HeaderValue::from_str(origin) {
                response.headers_mut().insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, value);
                response.headers_mut().insert(header::VARY, HeaderValue::from_static("Origin"));
            }
        }
    }
    response
}

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn err(status: StatusCode, msg: &str) -> Response {
    json(status, serde_json::json!({ "error": msg }).to_string())
}

fn engine_err(m: &crate::metrics::Metrics, e: EngineError) -> Response {
    m.write_5xx.inc();
    err(StatusCode::SERVICE_UNAVAILABLE, &e.to_string())
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn readyz(State(st): State<Arc<AppState>>) -> Response {
    if st.engine.ready() {
        (StatusCode::OK, "ready").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready").into_response()
    }
}

async fn metrics(State(st): State<Arc<AppState>>) -> Response {
    (StatusCode::OK, [(header::CONTENT_TYPE, "text/plain; version=0.0.4")], st.engine.metrics.render()).into_response()
}

pub struct Admit<'a>(&'a crate::metrics::Metrics, #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit);
impl Drop for Admit<'_> {
    fn drop(&mut self) {
        self.0.inflight.add(-1);
    }
}

pub fn admit(st: &AppState) -> Result<Admit<'_>, Response> {
    match st.sem.clone().try_acquire_owned() {
        Ok(p) => {
            st.engine.metrics.inflight.add(1);
            Ok(Admit(&st.engine.metrics, p))
        }
        Err(_) => {
            st.engine.metrics.rejected_overload.inc();
            let mut r = err(StatusCode::SERVICE_UNAVAILABLE, "too many in-flight requests");
            r.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            Err(r)
        }
    }
}

#[derive(Deserialize)]
struct WPoint {
    s: String,
    t: i64,
    v: f64,
}

#[derive(Deserialize)]
struct WriteReq {
    points: Vec<WPoint>,
}

/// Line protocol: `<series> <ts_ms> <value>` per line; `#` comments allowed.
pub fn parse_text(body: &[u8], max_points: usize) -> Result<Vec<Point>, String> {
    let text = std::str::from_utf8(body).map_err(|_| "body is not valid UTF-8".to_string())?;
    let mut out = Vec::new();
    for (ln, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut it = line.split_ascii_whitespace();
        let (Some(s), Some(t), Some(v), None) = (it.next(), it.next(), it.next(), it.next()) else {
            return Err(format!("line {}: expected '<series> <ts_ms> <value>'", ln + 1));
        };
        let ts: i64 = t.parse().map_err(|_| format!("line {}: bad timestamp", ln + 1))?;
        let val: f64 = v.parse().map_err(|_| format!("line {}: bad value", ln + 1))?;
        if out.len() >= max_points {
            return Err(format!("more than {max_points} points in one request"));
        }
        out.push(Point { series: s.to_owned(), ts, val });
    }
    Ok(out)
}

async fn write(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    let t0 = Instant::now();
    let m = &st.engine.metrics;
    m.write_requests.inc();
    let _permit = match admit(&st) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let max = st.engine.cfg.max_points_per_request;
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.starts_with("application/json"))
        .unwrap_or(false);

    let points = if is_json {
        match serde_json::from_slice::<WriteReq>(&body) {
            Ok(r) => {
                if r.points.len() > max {
                    return err(StatusCode::PAYLOAD_TOO_LARGE, &format!("more than {max} points in one request"));
                }
                r.points.into_iter().map(|p| Point { series: p.s, ts: p.t, val: p.v }).collect()
            }
            Err(e) => return err(StatusCode::BAD_REQUEST, &format!("invalid JSON: {e}")),
        }
    } else {
        match parse_text(&body, max) {
            Ok(p) => p,
            Err(e) => {
                let code =
                    if e.starts_with("more than") { StatusCode::PAYLOAD_TOO_LARGE } else { StatusCode::BAD_REQUEST };
                return err(code, &e);
            }
        }
    };
    if points.is_empty() {
        return err(StatusCode::BAD_REQUEST, "no points in request");
    }

    let res = st.engine.write(points).await;
    m.write_seconds.observe(t0.elapsed());
    match res {
        Ok(o) => {
            let body = serde_json::to_string(&o).unwrap_or_default();
            if o.backpressured > 0 {
                m.write_429.inc();
                let mut r = json(StatusCode::TOO_MANY_REQUESTS, body);
                r.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
                r
            } else if o.accepted == 0 && o.out_of_order == 0 && o.cardinality == 0 && o.invalid > 0 {
                json(StatusCode::BAD_REQUEST, body)
            } else {
                json(StatusCode::OK, body)
            }
        }
        Err(e) => engine_err(m, e),
    }
}

#[derive(Deserialize)]
struct QueryParams {
    series: String,
    from: Option<i64>,
    to: Option<i64>,
    limit: Option<usize>,
    #[serde(default)]
    include_forecast: bool,
}

async fn query(State(st): State<Arc<AppState>>, Query(q): Query<QueryParams>) -> Response {
    let t0 = Instant::now();
    let m = &st.engine.metrics;
    m.query_requests.inc();
    let _permit = match admit(&st) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let limit = q.limit.unwrap_or(10_000).clamp(1, 100_000);
    let result = if q.include_forecast {
        st.engine.query_with_forecast(&q.series, q.from.unwrap_or(0), q.to.unwrap_or(i64::MAX), limit).await
            .map(|samples| {
                let points: Vec<[serde_json::Value; 2]> = samples.iter()
                    .map(|sample| [sample.ts.into(), sample.value.into()]).collect();
                let forecast: Vec<serde_json::Value> = samples.iter().map(|sample| {
                    match sample.forecast {
                        Some(f) => serde_json::json!({ "ts": f.ts, "expected": f.expected, "sigma": f.sigma }),
                        None => serde_json::Value::Null,
                    }
                }).collect();
                serde_json::json!({ "series": q.series, "points": points, "forecast": forecast })
            })
    } else {
        st.engine.query(&q.series, q.from.unwrap_or(0), q.to.unwrap_or(i64::MAX), limit).await
            .map(|samples| {
                let points: Vec<[serde_json::Value; 2]> = samples.into_iter()
                    .map(|(t, v)| [t.into(), v.into()]).collect();
                serde_json::json!({ "series": q.series, "points": points })
            })
    };
    m.query_seconds.observe(t0.elapsed());
    match result {
        Ok(body) => json(StatusCode::OK, body.to_string()),
        Err(e) => engine_err(m, e),
    }
}

#[derive(Deserialize)]
struct AnomalyParams {
    limit: Option<usize>,
    series: Option<String>,
}

async fn anomalies(State(st): State<Arc<AppState>>, Query(q): Query<AnomalyParams>) -> Response {
    let limit = q.limit.unwrap_or(100).clamp(1, 2000);
    let v = st.engine.alerts.snapshot(limit, q.series.as_deref());
    json(StatusCode::OK, serde_json::to_string(&serde_json::json!({ "alerts": v })).unwrap_or_default())
}

#[derive(Deserialize)]
struct SeriesParams {
    limit: Option<usize>,
}

async fn series(State(st): State<Arc<AppState>>, Query(q): Query<SeriesParams>) -> Response {
    let limit = q.limit.unwrap_or(1000).clamp(1, 10_000);
    match st.engine.list_series(limit).await {
        Ok(v) => json(StatusCode::OK, serde_json::json!({ "series": v }).to_string()),
        Err(e) => engine_err(&st.engine.metrics, e),
    }
}

/// Dogfooding: the engine ingests its own health metrics every second and
/// runs the same anomaly detectors on them (series `vigil.self.*`).
pub async fn self_monitor(engine: Arc<Engine>, mut stop: tokio::sync::watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let m = engine.metrics.clone();
    let (mut pc, mut ps) = (m.write_seconds.count(), m.write_seconds.sum_seconds());
    let (mut fc, mut fs) = (m.fsync_seconds.count(), m.fsync_seconds.sum_seconds());
    let mut pa = m.points_accepted.get();
    let mut own_last = 0u64;
    let mut last_ts = 0i64;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => break,
        }
        let ts = now_ms().max(last_ts + 1);
        last_ts = ts;
        let mut pts = Vec::with_capacity(4);
        let mk = |n: &str, v: f64| Point { series: format!("vigil.self.{n}"), ts, val: v };

        let (c, s) = (m.write_seconds.count(), m.write_seconds.sum_seconds());
        if c > pc {
            pts.push(mk("write_latency_ms", (s - ps) / (c - pc) as f64 * 1e3));
        }
        (pc, ps) = (c, s);
        let (c, s) = (m.fsync_seconds.count(), m.fsync_seconds.sum_seconds());
        if c > fc {
            pts.push(mk("fsync_ms", (s - fs) / (c - fc) as f64 * 1e3));
        }
        (fc, fs) = (c, s);
        let a = m.points_accepted.get();
        let external = a.saturating_sub(pa).saturating_sub(own_last);
        pa = a;
        pts.push(mk("ingest_points_per_sec", external as f64));
        pts.push(mk("queue_depth", m.total_queue_depth() as f64));
        own_last = pts.len() as u64;
        let _ = engine.write(pts).await;
    }
}
