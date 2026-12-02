mod cache;
mod db;
mod pyjson;

use axum::{
    body::{to_bytes, Body},
    extract::{ConnectInfo, Request, State},
    http::{header, HeaderValue, Method, StatusCode},
    response::Response,
    Router,
};
use indexmap::IndexMap;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    env,
    fmt::Display,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

static LOG_LEVEL: AtomicU8 = AtomicU8::new(20);
fn log(level: u8, msg: &str) {
    if level >= LOG_LEVEL.load(Ordering::Relaxed) {
        let name = match level {
            10 => "DEBUG",
            20 => "INFO",
            30 => "WARNING",
            _ => "ERROR",
        };
        eprintln!(
            "{} {name} api {msg}",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f")
        );
    }
}

type Result<T> = std::result::Result<T, Failure>;
enum Failure {
    Busy,
    Cache(String),
    Internal(String),
}
impl Failure {
    fn message(&self) -> &str {
        match self {
            Self::Busy => "database busy",
            Self::Cache(s) | Self::Internal(s) => s,
        }
    }
}
fn internal(e: impl Display) -> Failure {
    Failure::Internal(e.to_string())
}

struct App {
    db: Arc<db::Pool>,
    cache: Arc<cache::Cache>,
    metrics: Mutex<Metrics>,
    receipts: PathBuf,
    // AnyIO's default limiter for FastAPI's synchronous route functions.
    sync_handlers: Semaphore,
}

#[derive(Default)]
struct Metrics {
    routes: IndexMap<String, Samples>,
    errors: HashMap<String, u64>,
}
#[derive(Default)]
struct Samples {
    count: u64,
    latency: VecDeque<f64>,
}
impl Metrics {
    fn record(&mut self, route: &str, duration: Duration, status: Option<StatusCode>) {
        if status.is_none_or(|s| s.is_server_error()) {
            *self.errors.entry(route.to_owned()).or_default() += 1;
        }
        if status.is_some() {
            let s = self.routes.entry(route.to_owned()).or_default();
            s.count += 1;
            if s.latency.len() == 500 {
                s.latency.pop_front();
            }
            s.latency.push_back(duration.as_secs_f64() * 1000.0);
        }
    }
    fn snapshot(&self) -> Value {
        Value::Object(self.routes.iter().map(|(key, data)| {
            let mut samples: Vec<_> = data.latency.iter().copied().collect();
            samples.sort_by(f64::total_cmp);
            let n = samples.len();
            let p95 = ((n as f64 * 0.95) as usize).checked_sub(1).unwrap_or(n - 1);
            let round = |x: f64| format!("{x:.1}").parse::<f64>().unwrap_or(x);
            (key.clone(), json!({"count": data.count, "errors": self.errors.get(key).copied().unwrap_or_default(), "p50_ms": round(samples[n/2]), "p95_ms": round(samples[p95])}))
        }).collect())
    }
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
    OpenApi,
    Docs,
    OAuth2,
    ReDoc,
}

fn route(path: &str) -> Option<Route<'_>> {
    // Starlette's path regexes use `$`, which also accepts a final newline.
    let fixed = path.strip_suffix('\n').unwrap_or(path);
    Some(match fixed {
        "/health" => Route::Health,
        "/metrics" => Route::Metrics,
        "/products" => Route::Products,
        "/orders" => Route::Orders,
        "/openapi.json" => Route::OpenApi,
        "/docs" => Route::Docs,
        "/docs/oauth2-redirect" => Route::OAuth2,
        "/redoc" => Route::ReDoc,
        _ => {
            let (prefix, tail) = path.strip_prefix('/')?.split_once('/')?;
            let segment = |s: &str| !s.is_empty() && !s.contains('/');
            match prefix {
                "products" if segment(tail) => Route::Product(tail),
                "cart" if segment(tail) => Route::Cart(tail),
                "orders" => {
                    let id = tail
                        .strip_suffix("/receipt")
                        .or_else(|| tail.strip_suffix("/receipt\n"))?;
                    if !segment(id) {
                        return None;
                    }
                    Route::Receipt(id)
                }
                _ => return None,
            }
        }
    })
}

fn response(status: u16, mime: Option<&'static str>, body: impl Into<Body>) -> Response {
    let mut out = Response::builder().status(status);
    if let Some(mime) = mime {
        out = out.header(header::CONTENT_TYPE, mime);
    }
    out.body(body.into()).expect("valid response metadata")
}
fn json_body(status: u16, body: impl Into<Body>) -> Response {
    response(status, Some("application/json"), body)
}
fn json_response(status: u16, data: Value) -> Response {
    json_body(status, data.to_string())
}
fn detail(status: u16, message: &str) -> Response {
    json_response(status, json!({"detail": message}))
}

async fn serve(State(app): State<Arc<App>>, req: Request) -> Response {
    let start = Instant::now();
    let path = percent_encoding::percent_decode_str(req.uri().path()).decode_utf8_lossy();
    let path = path.into_owned();
    let metric_path = path.replace(['\t', '\r', '\n'], "");
    let metric = metric_path
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .split('/')
        .nth(1)
        .filter(|s| !s.is_empty())
        .unwrap_or("root");
    let method = req.method().clone();
    let (resp, handled) = match dispatch(&app, &path, req).await {
        Ok(resp) => (resp, true),
        Err(Failure::Busy) => {
            log(
                40,
                &format!(
                    "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    app.db.timeout.as_secs_f64(),
                    app.db.max
                ),
            );
            (json_body(503, r#"{"error":"database busy"}"#), true)
        }
        Err(Failure::Cache(e)) => {
            log(40, &format!("redis error: {e}"));
            (json_body(500, r#"{"error":"cache error"}"#), true)
        }
        Err(Failure::Internal(e)) => {
            log(40, &format!("unhandled error: {e}"));
            let mut out = json_body(500, r#"{"error":"internal error"}"#);
            // Uvicorn closes an HTTP/1.x connection after the exception escapes middleware.
            out.headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
            (out, false)
        }
    };
    let elapsed = start.elapsed();
    app.metrics
        .lock()
        .unwrap()
        .record(metric, elapsed, handled.then_some(resp.status()));
    if handled {
        log(
            20,
            &format!(
                "{method} {metric_path} {} {:.0}ms",
                resp.status().as_u16(),
                elapsed.as_secs_f64() * 1000.0
            ),
        );
    }
    let mut resp = resp;
    resp.headers_mut()
        .insert(header::SERVER, HeaderValue::from_static("uvicorn"));
    if method == Method::HEAD {
        if let Some(n) = axum::body::HttpBody::size_hint(resp.body()).exact() {
            if let Ok(n) = HeaderValue::from_str(&n.to_string()) {
                resp.headers_mut().insert(header::CONTENT_LENGTH, n);
            }
        }
        *resp.body_mut() = Body::empty();
    }
    resp
}

async fn dispatch(app: &Arc<App>, path: &str, req: Request) -> Result<Response> {
    let Some(route) = route(path) else {
        if path != "/" && path.ends_with('/') {
            let target = path.trim_end_matches('/');
            if self::route(target).is_some() {
                return redirect(target, &req);
            }
        }
        return Ok(detail(404, "Not Found"));
    };
    let method = req.method();
    let allow = match route {
        Route::Cart(_) => "POST", // The POST route is registered first.
        Route::Orders => "POST",
        Route::OpenApi | Route::Docs | Route::OAuth2 | Route::ReDoc => "HEAD, GET",
        _ => "GET",
    };
    let allowed = method.as_str() == allow
        || match route {
            Route::Cart(_) => method == Method::GET,
            Route::OpenApi | Route::Docs | Route::OAuth2 | Route::ReDoc => {
                method == Method::GET || method == Method::HEAD
            }
            _ => false,
        };
    if !allowed {
        let mut out = detail(405, "Method Not Allowed");
        out.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static(allow));
        return Ok(out);
    }
    match route {
        Route::OpenApi => return Ok(json_body(200, include_str!("../framework/openapi.json"))),
        Route::Docs => return Ok(html(include_str!("../framework/docs.html"))),
        Route::OAuth2 => return Ok(html(include_str!("../framework/oauth2.html"))),
        Route::ReDoc => return Ok(html(include_str!("../framework/redoc.html"))),
        Route::Orders | Route::Cart(_) if method == Method::POST => {
            let bytes = to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(internal)?;
            let body = pyjson::parse_bytes(&bytes).map_err(internal)?;
            // Like the original single event loop, execute the write commands with no await.
            return match route {
                Route::Orders => {
                    let id = app.cache.enqueue(body)?;
                    Ok(json_response(202, json!({"id": id, "status": "queued"})))
                }
                Route::Cart(user) => {
                    app.cache.add_to_cart(user, body)?;
                    Ok(json_body(200, r#"{"ok":true}"#))
                }
                _ => unreachable!(),
            };
        }
        _ => (),
    }
    // FastAPI validates parameters before entering the sync thread limiter.
    let id = if let Route::Product(pid) = route {
        match parse_pid(pid) {
            Ok(id) => Some(id),
            Err(ty) => {
                return Ok(json_response(
                    422,
                    json!({"detail":[{"type":ty,"loc":["path","pid"],"msg":if ty == "int_parsing_size" {"Unable to parse input string as an integer, exceeded maximum size"} else {"Input should be a valid integer, unable to parse string as an integer"},"input":pid}]}),
                ))
            }
        }
    } else {
        None
    };
    let _slot = app
        .sync_handlers
        .acquire()
        .await
        .expect("sync limiter never closed");
    match route {
        Route::Health => Ok(json_body(200, r#"{"status":"ok"}"#)),
        Route::Metrics => {
            let mut out = app.metrics.lock().unwrap().snapshot();
            let cache = app.cache.clone();
            out["queue"] = tokio::task::spawn_blocking(move || cache.queue())
                .await
                .map_err(internal)?;
            Ok(json_response(200, out))
        }
        Route::Products | Route::Product(_) => {
            let category =
                url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
                    .filter(|(k, _)| k == "category")
                    .last()
                    .map_or_else(|| "cat-1".to_owned(), |(_, v)| v.into_owned());
            let products = app.db.products(category, id).await?;
            if products.is_null() {
                Ok(detail(404, "Not Found"))
            } else {
                Ok(json_response(200, products))
            }
        }
        Route::Cart(user) => {
            let cache = app.cache.clone();
            let user = user.to_owned();
            let cart = tokio::task::spawn_blocking(move || cache.get_cart(&user))
                .await
                .map_err(internal)??;
            Ok(json_body(200, cart))
        }
        Route::Receipt(id) => {
            let path = app.receipts.join(format!("{id}.txt"));
            tokio::task::spawn_blocking(move || {
                if !path.exists() {
                    return Ok(detail(404, "receipt not ready"));
                }
                let text = std::fs::read_to_string(path)
                    .map_err(internal)?
                    .replace("\r\n", "\n")
                    .replace('\r', "\n");
                Ok(response(200, Some("text/plain; charset=utf-8"), text))
            })
            .await
            .map_err(internal)?
        }
        _ => unreachable!(),
    }
}

fn html(body: &'static str) -> Response {
    response(200, Some("text/html; charset=utf-8"), body)
}

fn redirect(path: &str, req: &Request) -> Result<Response> {
    let local = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|a| a.0.ip().to_string() == "127.0.0.1");
    let scheme = if local {
        req.headers()
            .get_all("x-forwarded-proto")
            .iter()
            .last()
            .and_then(|x| x.to_str().ok())
            .map(str::trim)
            .filter(|s| matches!(*s, "http" | "https" | "ws" | "wss"))
            .unwrap_or("http")
    } else {
        "http"
    };
    let host = req
        .headers()
        .get(header::HOST)
        .map(|v| {
            v.as_bytes()
                .iter()
                .map(|&b| char::from(b))
                .collect::<String>()
        })
        .unwrap_or_else(|| "0.0.0.0:8000".into());
    let mut url = format!("{scheme}://{host}{path}");
    if let Some(query) = req.uri().query().filter(|q| !q.is_empty()) {
        url.push('?');
        url.push_str(query);
    }
    let mut location = String::new();
    for b in url.bytes() {
        use std::fmt::Write;
        if b.is_ascii_alphanumeric() || b"-._~:/%#?=@[]!$&'()*+,;".contains(&b) {
            location.push(char::from(b));
        } else {
            let _ = write!(location, "%{b:02X}");
        }
    }
    let mut out = response(307, None, Body::empty());
    out.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location).map_err(internal)?,
    );
    Ok(out)
}

fn parse_pid(input: &str) -> std::result::Result<String, &'static str> {
    let s = input.trim();
    let (negative, s) = if let Some(s) = s.strip_prefix('-') {
        (true, s)
    } else {
        (false, s.strip_prefix('+').unwrap_or(s))
    };
    let (digits, fraction) = s.split_once('.').unwrap_or((s, "0"));
    if fraction.is_empty()
        || !fraction.bytes().all(|c| c == b'0')
        || digits
            .split('_')
            .any(|run| run.is_empty() || !run.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err("int_parsing");
    }
    let digits = digits.replace('_', "");
    let nonzero = digits.trim_start_matches('0');
    if nonzero.len() > 4300 {
        return Err("int_parsing_size");
    }
    Ok(if nonzero.is_empty() {
        "0".into()
    } else if negative {
        format!("-{nonzero}")
    } else {
        nonzero.into()
    })
}

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}
async fn shutdown() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
    tokio::select! { _ = term.recv() => (), _ = tokio::signal::ctrl_c() => (), }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let level = match setting("LOG_LEVEL", "INFO").as_str() {
        "DEBUG" => 10,
        "INFO" => 20,
        "WARNING" | "WARN" => 30,
        "ERROR" => 40,
        "CRITICAL" | "FATAL" => 50,
        "NOTSET" => 0,
        _ => return Err("invalid LOG_LEVEL".into()),
    };
    LOG_LEVEL.store(level, Ordering::Relaxed);
    let host = env::var("DB_HOST")?;
    let dsn = format!(
        "host={host} port={} dbname={} user={} password={} connect_timeout=2",
        setting("DB_PORT", "5432"),
        env::var("DB_NAME")?,
        env::var("DB_USER")?,
        env::var("DB_PASSWORD")?
    );
    let max: usize = setting("DB_POOL_MAX", "10").trim().parse()?;
    if max == 0 {
        return Err("DB_POOL_MAX must be at least 1".into());
    }
    let timeout = Duration::try_from_secs_f64(setting("DB_POOL_TIMEOUT", "3").trim().parse()?)?;
    let cache = Arc::new(cache::Cache::new(&env::var("REDIS_URL")?)?);
    let app = Arc::new(App {
        db: db::Pool::new(dsn, max, timeout),
        cache,
        metrics: Mutex::new(Metrics::default()),
        receipts: setting("RECEIPTS_DIR", "/data/receipts").into(),
        sync_handlers: Semaphore::new(40),
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await?;
    log(20, &format!("api started pool_max={max} db_host={host}"));
    axum::serve(
        listener,
        Router::new()
            .fallback(serve)
            .with_state(app)
            .into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown())
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn product_id_coercion() {
        for (raw, id) in [
            ("+1", "1"),
            (" -00_0.00 ", "0"),
            ("-1_000", "-1000"),
            ("9223372036854775808", "9223372036854775808"),
        ] {
            assert_eq!(parse_pid(raw).unwrap(), id);
        }
        for raw in ["1e1", "1.", "1.01", "1__2", "１２", "1.0_0", "+_1", " "] {
            assert_eq!(parse_pid(raw), Err("int_parsing"));
        }
        assert_eq!(parse_pid(&"1".repeat(4301)), Err("int_parsing_size"));
    }

    #[test]
    fn metrics_count_handled_responses_and_limit_latency_window() {
        let mut stats = Metrics::default();
        stats.record("only-unhandled", Duration::from_millis(1), None);
        stats.record("products", Duration::from_millis(99), None);
        stats.record(
            "products",
            Duration::from_millis(1),
            Some(StatusCode::SERVICE_UNAVAILABLE),
        );
        stats.record(
            "products",
            Duration::from_millis(2),
            Some(StatusCode::NOT_FOUND),
        );
        assert_eq!(
            stats.snapshot(),
            json!({"products":{"count":2,"errors":2,"p50_ms":2.0,"p95_ms":1.0}})
        );
        for ms in 1..=500 {
            stats.record("products", Duration::from_millis(ms), Some(StatusCode::OK));
        }
        assert_eq!(
            stats.snapshot(),
            json!({"products":{"count":502,"errors":2,"p50_ms":251.0,"p95_ms":475.0}})
        );
    }
}
