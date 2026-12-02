mod cache;
mod db;
mod pyjson;

use std::{
    collections::{HashMap, VecDeque},
    env, fmt, io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    http::{StatusCode as Status, header},
    response::Response,
};
use cache::{Cache, CacheError};
use chrono::Local;
use db::Db;
use indexmap::IndexMap;
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use pyjson::{Format, dumps};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;

struct App {
    db: Db,
    cache: Cache,
    receipts: PathBuf,
    metrics: Mutex<MetricsState>,
    sync_workers: Semaphore,
}

#[derive(Default)]
struct MetricsState {
    completed: IndexMap<String, Samples>,
    errors: HashMap<String, u64>,
}

#[derive(Default)]
struct Samples {
    count: u64,
    latency: VecDeque<f64>,
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum LogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}
static LOG_LEVEL: std::sync::OnceLock<LogLevel> = std::sync::OnceLock::new();

fn config(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_owned())
}

fn log(level: LogLevel, message: fmt::Arguments<'_>) {
    if level >= *LOG_LEVEL.get().unwrap_or(&LogLevel::Info) {
        let level = match level {
            LogLevel::Debug => "DEBUG",
            LogLevel::Info => "INFO",
            LogLevel::Warning => "WARNING",
            LogLevel::Error => "ERROR",
            LogLevel::Critical => "CRITICAL",
        };
        eprintln!(
            "{} {level} api {message}",
            Local::now().format("%Y-%m-%d %H:%M:%S,%3f")
        );
    }
}

#[derive(Debug)]
enum Failure {
    DbBusy,
    Cache(String),
    Internal(String),
}

impl Failure {
    fn internal(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }
    fn response(self) -> (Response, bool) {
        match self {
            Self::DbBusy => (
                static_json(Status::SERVICE_UNAVAILABLE, r#"{"error":"database busy"}"#),
                true,
            ),
            Self::Cache(err) => {
                log(LogLevel::Error, format_args!("redis error: {err}"));
                (
                    static_json(Status::INTERNAL_SERVER_ERROR, r#"{"error":"cache error"}"#),
                    true,
                )
            }
            Self::Internal(err) => {
                log(LogLevel::Error, format_args!("unhandled error: {err}"));
                // FastAPI's catch-all handler runs outside the metrics middleware.
                (
                    static_json(
                        Status::INTERNAL_SERVER_ERROR,
                        r#"{"error":"internal error"}"#,
                    ),
                    false,
                )
            }
        }
    }
}

impl<E: std::error::Error> From<E> for Failure {
    fn from(error: E) -> Self {
        Self::internal(error.to_string())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let level = match config("LOG_LEVEL", "INFO").as_str() {
        "DEBUG" | "NOTSET" => LogLevel::Debug,
        "INFO" => LogLevel::Info,
        "WARN" | "WARNING" => LogLevel::Warning,
        "ERROR" => LogLevel::Error,
        "FATAL" | "CRITICAL" => LogLevel::Critical,
        _ => return Err(io::Error::other("unknown LOG_LEVEL").into()),
    };
    let _ = LOG_LEVEL.set(level);
    let app = Arc::new(App {
        cache: Cache::new(&env::var("REDIS_URL")?)?,
        db: Db::open()?,
        receipts: PathBuf::from(config("RECEIPTS_DIR", "/data/receipts")),
        metrics: Mutex::default(),
        sync_workers: Semaphore::new(40),
    });
    let router = Router::new().fallback(handle).with_state(app);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, 8000)).await?;
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown())
    .await?;
    Ok(())
}

async fn shutdown() {
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
}

async fn handle(State(app): State<Arc<App>>, request: Request) -> Response {
    let start = Instant::now();
    let path = percent_decode_str(request.uri().path())
        .decode_utf8_lossy()
        .into_owned();
    let method = request.method().clone();
    let (mut response, counted) = match dispatch(&app, request, &path).await {
        Ok(response) => (response, true),
        Err(err) => err.response(),
    };
    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
    let route = match path.split('/').nth(1) {
        Some(s) if !s.is_empty() => s,
        _ => "root",
    };
    {
        let mut all = app.metrics.lock().unwrap();
        if response.status().is_server_error() {
            *all.errors.entry(route.to_owned()).or_default() += 1;
        }
        if counted {
            let s = all.completed.entry(route.to_owned()).or_default();
            s.count += 1;
            if s.latency.len() == 500 {
                s.latency.pop_front();
            }
            s.latency.push_back(elapsed);
        }
    }
    if counted {
        log(
            LogLevel::Info,
            format_args!(
                "{method} {path} {} {elapsed:.0}ms",
                response.status().as_u16()
            ),
        );
    }
    response
        .headers_mut()
        .insert(header::SERVER, "uvicorn".parse().unwrap());
    if method == "HEAD" {
        *response.body_mut() = Body::empty();
    }
    response
}

fn response(
    status: Status,
    content_type: Option<&'static str>,
    body: impl Into<Body>,
    len: usize,
) -> Response {
    let mut res = Response::builder()
        .status(status)
        .header(header::CONTENT_LENGTH, len);
    if let Some(ty) = content_type {
        res = res.header(header::CONTENT_TYPE, ty);
    }
    res.body(body.into()).unwrap()
}
fn static_json(status: Status, body: &'static str) -> Response {
    response(status, Some("application/json"), body, body.len())
}
fn json_response(status: Status, value: &Value) -> Result<Response, Failure> {
    let body = dumps(value, Format::Http)?;
    let len = body.len();
    Ok(response(status, Some("application/json"), body, len))
}
fn not_found() -> Response {
    static_json(Status::NOT_FOUND, r#"{"detail":"Not Found"}"#)
}

#[derive(Clone, Copy)]
enum Route<'a> {
    Health,
    Metrics,
    Products,
    Product(&'a str),
    Cart(&'a str),
    Orders,
    Receipt(&'a str),
    Doc(&'static str, &'static str),
}
use Route::*;

fn route(path: &str) -> Option<Route<'_>> {
    let exact = match path {
        "/health" => Health,
        "/metrics" => Metrics,
        "/products" => Products,
        "/orders" => Orders,
        "/openapi.json" => Doc(include_str!("../assets/openapi.json"), "application/json"),
        "/docs" => Doc(include_str!("../assets/docs"), "text/html; charset=utf-8"),
        "/docs/oauth2-redirect" => Doc(
            include_str!("../assets/docs-oauth2-redirect"),
            "text/html; charset=utf-8",
        ),
        "/redoc" => Doc(include_str!("../assets/redoc"), "text/html; charset=utf-8"),
        _ => {
            let mut parts = path.strip_prefix('/')?.split('/');
            let (resource, id) = (parts.next()?, parts.next()?);
            if id.is_empty() {
                return None;
            }
            match (resource, parts.next(), parts.next()) {
                ("products", None, None) => Product(id),
                ("cart", None, None) => Cart(id),
                ("orders", Some("receipt"), None) => Receipt(id),
                _ => return None,
            }
        }
    };
    Some(exact)
}

fn redirect(request: &Request, path: &str) -> Result<Response, Failure> {
    // The trailing slash check is done on the decoded ASGI path. Starlette's
    // redirect response quotes it while keeping the existing URL delimiters.
    const QUOTE: &AsciiSet = &CONTROLS
        .add(b' ')
        .add(b'"')
        .add(b'<')
        .add(b'>')
        .add(b'\\')
        .add(b'^')
        .add(b'`')
        .add(b'{')
        .add(b'|')
        .add(b'}');
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or_else(|| request.uri().authority().map(|a| a.as_str()));
    let scheme = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .filter(|ConnectInfo(addr)| addr.ip() == Ipv4Addr::LOCALHOST)
        .and_then(|_| request.headers().get("x-forwarded-proto"))
        .and_then(|h| h.to_str().ok())
        .map(str::trim)
        .filter(|s| *s == "https")
        .unwrap_or("http");
    let target = match host {
        Some(host) => format!("{scheme}://{host}{path}"),
        None => format!("{scheme}://127.0.0.1:8000{path}"),
    };
    let target = match request.uri().query() {
        Some(q) if !q.is_empty() => format!("{target}?{q}"),
        _ => target,
    };
    let mut res = response(Status::TEMPORARY_REDIRECT, None, "", 0);
    res.headers_mut().insert(
        header::LOCATION,
        utf8_percent_encode(&target, QUOTE).to_string().parse()?,
    );
    Ok(res)
}

async fn dispatch(app: &App, request: Request, path: &str) -> Result<Response, Failure> {
    let Some(matched) = route(path) else {
        if path.ends_with('/') && route(path.trim_end_matches('/')).is_some() {
            return redirect(&request, path.trim_end_matches('/'));
        }
        return Ok(not_found());
    };
    let method = request.method().as_str();
    let allowed = match matched {
        Cart(_) | Orders => "POST",
        Doc(..) => "GET, HEAD",
        _ => "GET",
    };
    if !(method == allowed
        || matches!(
            (matched, method),
            (Cart(_), "GET") | (Doc(..), "GET" | "HEAD")
        ))
    {
        let mut res = static_json(
            Status::METHOD_NOT_ALLOWED,
            r#"{"detail":"Method Not Allowed"}"#,
        );
        res.headers_mut()
            .insert(header::ALLOW, allowed.parse().unwrap());
        return Ok(res);
    }
    let value = match matched {
        Doc(body, ty) => return Ok(response(Status::OK, Some(ty), body, body.len())),
        Health => {
            let _worker = app.sync_workers.acquire().await?;
            json!({"status": "ok"})
        }
        Metrics => {
            let _worker = app.sync_workers.acquire().await?;
            metrics(app).await
        }
        Products => {
            let category =
                url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
                    .filter(|(key, _)| key == "category")
                    .last()
                    .map(|(_, value)| value);
            let _worker = app.sync_workers.acquire().await?;
            app.db
                .products(category.as_deref().unwrap_or("cat-1"))
                .await?
        }
        Product(raw) => {
            let pid = match parse_pid(raw) {
                Ok(pid) => pid,
                Err((kind, msg)) => {
                    return json_response(
                        Status::UNPROCESSABLE_ENTITY,
                        &json!({
                            "detail": [{"type": kind, "loc": ["path", "pid"], "msg": msg, "input": raw}]
                        }),
                    );
                }
            };
            let _worker = app.sync_workers.acquire().await?;
            match app.db.product(pid).await? {
                Some(value) => value,
                None => return Ok(not_found()),
            }
        }
        Cart(user) if method == "POST" => {
            let body = request_json(request).await?;
            let product = required(&body, "product_id")?;
            let field = match product {
                Value::String(s) => s.clone(),
                val => dumps(val, Format::Repr)?,
            };
            let body = dumps(&body, Format::Redis)?;
            let key = format!("cart:{user}");
            let _write = app.cache.writes.lock().await;
            app.cache
                .run::<()>(redis::cmd("HSET").arg(&key).arg(field).arg(body))
                .await?;
            app.cache
                .run::<()>(redis::cmd("EXPIRE").arg(&key).arg(3600))
                .await?;
            json!({"ok": true})
        }
        Cart(user) => {
            let _worker = app.sync_workers.acquire().await?;
            let fields: Vec<String> = app
                .cache
                .run(redis::cmd("HGETALL").arg(format!("cart:{user}")))
                .await?;
            let mut objects = Map::new();
            for pair in fields.chunks_exact(2) {
                objects.insert(pair[0].clone(), pyjson::loads(pair[1].as_bytes())?);
            }
            Value::Object(objects)
        }
        Orders => {
            let body = request_json(request).await?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = Value::Object(Map::from_iter([
                ("id".into(), Value::String(id.clone())),
                ("user_id".into(), required(&body, "user_id")?.clone()),
                ("items".into(), required(&body, "items")?.clone()),
            ]));
            let _write = app.cache.writes.lock().await;
            app.cache
                .run::<()>(
                    redis::cmd("LPUSH")
                        .arg("orders")
                        .arg(dumps(&order, Format::Redis)?),
                )
                .await?;
            return json_response(Status::ACCEPTED, &json!({"id": id, "status": "queued"}));
        }
        Receipt(id) => {
            let _worker = app.sync_workers.acquire().await?;
            let file = app.receipts.join(format!("{id}.txt"));
            if tokio::fs::metadata(&file).await.is_err() {
                return Ok(static_json(
                    Status::NOT_FOUND,
                    r#"{"detail":"receipt not ready"}"#,
                ));
            }
            let body = tokio::fs::read_to_string(file)
                .await?
                .replace("\r\n", "\n")
                .replace('\r', "\n");
            let len = body.len();
            return Ok(response(
                Status::OK,
                Some("text/plain; charset=utf-8"),
                body,
                len,
            ));
        }
    };
    json_response(Status::OK, &value)
}

async fn request_json(request: Request) -> Result<Value, Failure> {
    let body = to_bytes(request.into_body(), usize::MAX).await?;
    pyjson::loads(&body)
}

fn required<'a>(body: &'a Value, key: &str) -> Result<&'a Value, Failure> {
    body.get(key)
        .ok_or_else(|| Failure::internal(format!("missing JSON field {key}")))
}

async fn metrics(app: &App) -> Value {
    let mut out = Map::new();
    {
        let stats = app.metrics.lock().unwrap();
        for (route, stat) in &stats.completed {
            let mut s: Vec<_> = stat.latency.iter().copied().collect();
            s.sort_unstable_by(f64::total_cmp);
            let p95_idx = (s.len() * 95 / 100).checked_sub(1).unwrap_or(s.len() - 1);
            out.insert(
                route.clone(),
                json!({
                    "count": stat.count, "errors": stats.errors.get(route).copied().unwrap_or(0),
                    "p50_ms": (s[s.len()/2] * 10.0).round_ties_even() / 10.0,
                    "p95_ms": (s[p95_idx] * 10.0).round_ties_even() / 10.0,
                }),
            );
        }
    }
    async fn queue(cache: &Cache) -> Result<Value, CacheError> {
        let pending: i64 = cache.run(redis::cmd("LLEN").arg("orders")).await?;
        let processing: i64 = cache
            .run(redis::cmd("LLEN").arg("orders:processing"))
            .await?;
        let failed: i64 = cache.run(redis::cmd("LLEN").arg("orders:failed")).await?;
        Ok(
            json!({"orders_pending": pending, "orders_processing": processing, "orders_failed": failed}),
        )
    }
    out.insert(
        "queue".into(),
        queue(&app.cache)
            .await
            .unwrap_or_else(|e| json!({"error": e.message})),
    );
    Value::Object(out)
}

fn parse_pid(raw: &str) -> Result<Option<i64>, (&'static str, &'static str)> {
    const BAD: (&str, &str) = (
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    );
    const LARGE: (&str, &str) = (
        "int_parsing_size",
        "Unable to parse input string as an integer, exceeded maximum size",
    );
    let raw = raw.trim();
    let negative = raw.starts_with('-');
    let magnitude = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    let integer = match magnitude.split_once('.') {
        Some((integer, fraction))
            if !fraction.is_empty() && fraction.bytes().all(|b| b == b'0') =>
        {
            integer
        }
        Some(_) => return Err(BAD),
        None => magnitude,
    };
    let mut digits = String::with_capacity(integer.len());
    let mut last_digit = false;
    for b in integer.bytes() {
        if b.is_ascii_digit() {
            digits.push(b as char);
            last_digit = true;
        } else if b == b'_' && last_digit {
            last_digit = false;
        } else {
            return Err(BAD);
        }
    }
    if !last_digit {
        return Err(BAD);
    }
    let digits = digits.trim_start_matches('0');
    if digits.len() > 4300 {
        return Err(LARGE);
    }
    if digits.is_empty() {
        return Ok(Some(0));
    }
    let magnitude = digits.parse::<u64>().ok();
    Ok(magnitude.and_then(|n| i64::try_from(if negative { -(n as i128) } else { n as i128 }).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_integers_match_coercion_and_bigint_bounds() {
        assert_eq!(parse_pid(" +001_9.000 "), Ok(Some(19)));
        assert_eq!(parse_pid("-9223372036854775808"), Ok(Some(i64::MIN)));
        assert_eq!(parse_pid("9223372036854775808"), Ok(None));
        assert_eq!(parse_pid("+1.2").unwrap_err().0, "int_parsing");
        assert_eq!(
            parse_pid(&"1".repeat(4301)).unwrap_err().0,
            "int_parsing_size"
        );
    }
}
