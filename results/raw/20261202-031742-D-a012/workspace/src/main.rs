mod cache;
mod db;
mod pyjson;

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    response::Response,
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::VecDeque,
    env, fmt,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Instant,
};

static LOG_LEVEL: AtomicU8 = AtomicU8::new(20);
fn log(level: u8, args: fmt::Arguments<'_>) {
    if level >= LOG_LEVEL.load(Ordering::Relaxed) {
        let label = match level {
            40 => "ERROR",
            30 => "WARNING",
            _ => "INFO",
        };
        eprintln!("{label} api {args}");
    }
}
fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

struct App {
    db: Arc<db::Pool>,
    cache: cache::Cache,
    receipts: String,
    stats: Mutex<indexmap::IndexMap<String, Stats>>,
}
#[derive(Default)]
struct Stats {
    count: u64,
    errors: u64,
    latency: VecDeque<f64>,
}

#[derive(Debug)]
enum Fault {
    PoolTimeout,
    Redis(redis::RedisError),
    Internal(String),
}
impl Fault {
    fn internal(e: impl fmt::Display) -> Self {
        Self::Internal(e.to_string())
    }
}
impl From<tokio_postgres::Error> for Fault {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::internal(e)
    }
}
impl From<redis::RedisError> for Fault {
    fn from(e: redis::RedisError) -> Self {
        Self::Redis(e)
    }
}

fn response(status: StatusCode, mime: Option<&'static str>, body: impl Into<Body>) -> Response {
    let mut resp = Response::new(body.into());
    *resp.status_mut() = status;
    if let Some(mime) = mime {
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    }
    resp
}
fn json_body(status: StatusCode, body: impl Into<Body>) -> Response {
    response(status, Some("application/json"), body)
}
fn json_response(status: StatusCode, value: impl Serialize) -> Result<Response, Fault> {
    let body = serde_json::to_vec(&value).map_err(Fault::internal)?;
    Ok(json_body(status, body))
}
fn not_found() -> Response {
    json_body(StatusCode::NOT_FOUND, r#"{"detail":"Not Found"}"#)
}

#[derive(Clone, Copy)]
enum Route<'a> {
    Health,
    Metrics,
    Products,
    Product(&'a str),
    CartWrite(&'a str),
    CartRead(&'a str),
    Order,
    Receipt(&'a str),
    OpenApi,
    Docs,
    OAuth,
    Redoc,
}
impl Route<'_> {
    fn allow(self) -> &'static str {
        match self {
            Self::CartWrite(_) | Self::Order => "POST",
            Self::OpenApi | Self::Docs | Self::OAuth | Self::Redoc => "HEAD, GET",
            _ => "GET",
        }
    }
    fn matches(self, method: &Method) -> bool {
        match self.allow() {
            "POST" => method == Method::POST,
            "GET" => method == Method::GET,
            _ => method == Method::GET || method == Method::HEAD,
        }
    }
}
fn routes(path: &str) -> [Option<Route<'_>>; 2] {
    use Route::*;
    let one = |r| [Some(r), None];
    match path {
        "/health" => one(Health),
        "/metrics" => one(Metrics),
        "/products" => one(Products),
        "/orders" => one(Order),
        "/openapi.json" => one(OpenApi),
        "/docs" => one(Docs),
        "/docs/oauth2-redirect" => one(OAuth),
        "/redoc" => one(Redoc),
        _ => {
            let mut parts = path.split('/');
            match (
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
            ) {
                (Some(""), Some("products"), Some(id), None, _) if !id.is_empty() => {
                    one(Product(id))
                }
                (Some(""), Some("cart"), Some(user), None, _) if !user.is_empty() => {
                    [Some(CartWrite(user)), Some(CartRead(user))]
                }
                (Some(""), Some("orders"), Some(id), Some("receipt"), None) if !id.is_empty() => {
                    one(Receipt(id))
                }
                _ => [None, None],
            }
        }
    }
}

async fn request(State(app): State<Arc<App>>, req: Request) -> Response {
    let start = Instant::now();
    let path = percent_encoding::percent_decode_str(req.uri().path()).decode_utf8_lossy();
    let method = req.method().clone();
    let route = path
        .split('/')
        .nth(1)
        .filter(|r| !r.is_empty())
        .unwrap_or("root")
        .to_owned();
    let path = path.into_owned();
    let result = dispatch(&app, req, &path).await;
    let (mut resp, unhandled) = match result {
        Ok(resp) => (resp, false),
        Err(Fault::PoolTimeout) => {
            log(
                40,
                format_args!(
                    "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    app.db.timeout.as_secs_f64(),
                    app.db.max
                ),
            );
            (
                json_body(
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"error":"database busy"}"#,
                ),
                false,
            )
        }
        Err(Fault::Redis(e)) if cache::response_error(&e) => {
            log(40, format_args!("redis error: {}", cache::message(&e)));
            (
                json_body(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"error":"cache error"}"#,
                ),
                false,
            )
        }
        Err(e) => {
            match e {
                Fault::Redis(e) => log(40, format_args!("unhandled error: {}", cache::message(&e))),
                Fault::Internal(e) => log(40, format_args!("unhandled error: {e}")),
                _ => {}
            }
            (
                json_body(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"error":"internal error"}"#,
                ),
                true,
            )
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut stats = app.stats.lock().expect("metrics mutex");
        let s = stats.entry(route).or_default();
        if resp.status().is_server_error() {
            s.errors += 1;
        }
        if !unhandled {
            s.count += 1;
            if s.latency.len() == 500 {
                s.latency.pop_front();
            }
            s.latency.push_back(ms);
        }
    }
    if unhandled {
        resp.headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    } else {
        log(
            20,
            format_args!("{method} {path} {} {ms:.0}ms", resp.status().as_u16()),
        );
    }
    resp.headers_mut()
        .insert(header::SERVER, HeaderValue::from_static("uvicorn"));
    if method == Method::HEAD {
        use axum::body::HttpBody;
        if let Some(len) = resp.body().size_hint().exact() {
            if let Ok(len) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(header::CONTENT_LENGTH, len);
            }
        }
        *resp.body_mut() = Body::empty();
    }
    resp
}

async fn dispatch(app: &App, req: Request, path: &str) -> Result<Response, Fault> {
    let candidates = routes(path);
    if let Some(route) = candidates
        .iter()
        .flatten()
        .find(|r| r.matches(req.method()))
    {
        return endpoint(app, req, *route).await;
    }
    if let Some(route) = candidates[0] {
        let mut resp = json_body(
            StatusCode::METHOD_NOT_ALLOWED,
            r#"{"detail":"Method Not Allowed"}"#,
        );
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static(route.allow()));
        return Ok(resp);
    }
    if path != "/" {
        let toggled = if path.ends_with('/') {
            path.trim_end_matches('/').to_owned()
        } else {
            format!("{path}/")
        };
        if routes(&toggled)[0].is_some() {
            let trusted = req
                .extensions()
                .get::<ConnectInfo<SocketAddr>>()
                .is_some_and(|c| c.0.ip().to_string() == "127.0.0.1");
            let scheme = if trusted
                && req
                    .headers()
                    .get("x-forwarded-proto")
                    .is_some_and(|p| p == "https")
            {
                "https"
            } else {
                "http"
            };
            let authority = req
                .headers()
                .get(header::HOST)
                .map(|v| {
                    v.as_bytes()
                        .iter()
                        .map(|b| char::from(*b))
                        .collect::<String>()
                })
                .unwrap_or_else(|| "0.0.0.0:8000".into());
            let url = match req.uri().query().filter(|q| !q.is_empty()) {
                Some(q) => format!("{scheme}://{authority}{toggled}?{q}"),
                None => format!("{scheme}://{authority}{toggled}"),
            };
            let mut location = String::new();
            use std::fmt::Write;
            for b in url.bytes() {
                if b.is_ascii_alphanumeric() || b"-._~:/%#?=@[]!$&'()*+,;".contains(&b) {
                    location.push(char::from(b));
                } else {
                    let _ = write!(location, "%{b:02X}");
                }
            }
            let mut resp = response(StatusCode::TEMPORARY_REDIRECT, None, Body::empty());
            resp.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(&location).map_err(Fault::internal)?,
            );
            return Ok(resp);
        }
    }
    Ok(not_found())
}

async fn parse_body(req: Request) -> Result<pyjson::Value, Fault> {
    let body = to_bytes(req.into_body(), usize::MAX)
        .await
        .map_err(Fault::internal)?;
    pyjson::parse(&body).map_err(Fault::internal)
}

async fn endpoint(app: &App, req: Request, route: Route<'_>) -> Result<Response, Fault> {
    use Route::*;
    Ok(match route {
        Health => json_body(StatusCode::OK, r#"{"status":"ok"}"#),
        Metrics => return metrics(app).await,
        Products => {
            let category = req.uri().query().and_then(|q| {
                form_urlencoded::parse(q.as_bytes())
                    .filter(|(k, _)| k == "category")
                    .last()
                    .map(|(_, v)| v)
            });
            let rows = app
                .db
                .acquire()
                .await?
                .products(category.as_deref().unwrap_or("cat-1"))
                .await?;
            return json_response(StatusCode::OK, rows);
        }
        Product(id) => {
            let pid = match product_id(id) {
                Ok(pid) => pid,
                Err(size) => {
                    return json_response(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        json!({"detail":[{
                            "type": if size {"int_parsing_size"} else {"int_parsing"}, "loc":["path","pid"],
                            "msg": if size {"Unable to parse input string as an integer, exceeded maximum size"} else {"Input should be a valid integer, unable to parse string as an integer"},
                            "input":id
                        }]}),
                    );
                }
            };
            match app.db.acquire().await?.product(&pid).await? {
                Some(row) => return json_response(StatusCode::OK, row),
                None => not_found(),
            }
        }
        CartWrite(user) => {
            let data = parse_body(req).await?;
            let field = data
                .get("product_id")
                .map_err(Fault::internal)?
                .python_str();
            let key = format!("cart:{user}");
            let _write = app.cache.writes.lock().await;
            app.cache
                .run::<i64>(redis::cmd("HSET").arg(&key).arg(field).arg(data.dump()))
                .await?;
            app.cache
                .run::<i64>(redis::cmd("EXPIRE").arg(key).arg(3600))
                .await?;
            json_body(StatusCode::OK, r#"{"ok":true}"#)
        }
        CartRead(user) => {
            let fields: Vec<(String, Vec<u8>)> = app
                .cache
                .run(redis::cmd("HGETALL").arg(format!("cart:{user}")))
                .await?;
            let obj = fields
                .into_iter()
                .map(|(k, v)| {
                    std::str::from_utf8(&v).map_err(Fault::internal)?;
                    // Redis decode_responses=True passes str, not bytes, to json.loads.
                    if v.starts_with(b"\xef\xbb\xbf") {
                        return Err(Fault::internal("unexpected UTF-8 BOM"));
                    }
                    Ok((k, pyjson::parse(&v).map_err(Fault::internal)?))
                })
                .collect::<Result<_, Fault>>()?;
            json_body(
                StatusCode::OK,
                pyjson::Value::Object(obj)
                    .compact()
                    .map_err(Fault::internal)?,
            )
        }
        Order => {
            let data = parse_body(req).await?;
            let id = uuid::Uuid::new_v4().to_string();
            let pyjson::Value::Object(mut input) = data else {
                return Err(Fault::internal("expected JSON object"));
            };
            let payload = pyjson::Value::Object(indexmap::IndexMap::from([
                ("id".into(), pyjson::Value::String(id.clone())),
                (
                    "user_id".into(),
                    input
                        .swap_remove("user_id")
                        .ok_or_else(|| Fault::internal("missing user_id"))?,
                ),
                (
                    "items".into(),
                    input
                        .swap_remove("items")
                        .ok_or_else(|| Fault::internal("missing items"))?,
                ),
            ]));
            let _write = app.cache.writes.lock().await;
            app.cache
                .run::<i64>(redis::cmd("LPUSH").arg("orders").arg(payload.dump()))
                .await?;
            return json_response(StatusCode::ACCEPTED, json!({"id":id,"status":"queued"}));
        }
        Receipt(id) => {
            let path = std::path::Path::new(&app.receipts).join(format!("{id}.txt"));
            match tokio::fs::metadata(&path).await {
                Ok(meta) if meta.is_dir() => return Err(Fault::internal("receipt is a directory")),
                Ok(_) => {
                    let text = tokio::fs::read_to_string(&path)
                        .await
                        .map_err(Fault::internal)?;
                    let text = if text.contains('\r') {
                        text.replace("\r\n", "\n").replace('\r', "\n")
                    } else {
                        text
                    };
                    response(StatusCode::OK, Some("text/plain; charset=utf-8"), text)
                }
                Err(_) => json_body(StatusCode::NOT_FOUND, r#"{"detail":"receipt not ready"}"#),
            }
        }
        OpenApi => json_body(StatusCode::OK, include_str!("../assets/openapi.json")),
        Docs => response(
            StatusCode::OK,
            Some("text/html; charset=utf-8"),
            include_str!("../assets/docs.html"),
        ),
        OAuth => response(
            StatusCode::OK,
            Some("text/html; charset=utf-8"),
            include_str!("../assets/oauth.html"),
        ),
        Redoc => response(
            StatusCode::OK,
            Some("text/html; charset=utf-8"),
            include_str!("../assets/redoc.html"),
        ),
    })
}

fn product_id(s: &str) -> Result<String, bool> {
    fn int(s: &str) -> Option<&str> {
        let digits = s.strip_prefix('-').unwrap_or(s);
        if digits.is_empty()
            || (digits.len() > 1 && digits.starts_with('0'))
            || !digits.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some(digits)
    }
    if let Some(digits) = int(s) {
        return if digits.len() > 4300 {
            Err(true)
        } else {
            Ok(s.to_owned())
        };
    }
    let s = s.trim();
    let s = s
        .strip_prefix('+')
        .filter(|t| !t.starts_with('-'))
        .unwrap_or(s);
    let (negative, mut s) = if let Some(s) = s.strip_prefix('-') {
        (true, s)
    } else {
        (false, s)
    };
    if !matches!(s.as_bytes().first(), Some(b'0'..=b'9')) {
        return Err(false);
    }
    if s.starts_with('0') {
        let rest = s.trim_start_matches(['0', '_']);
        s = if rest.is_empty() || rest.starts_with('.') {
            &s[s.len() - rest.len() - 1..]
        } else {
            rest
        };
    }
    if let Some((a, b)) = s.split_once('.') {
        if !b.is_empty() && b.bytes().all(|b| b == b'0') {
            s = a;
        }
    }
    if s.starts_with('_') || s.ends_with('_') || s.contains("__") {
        return Err(false);
    }
    let digits = s.replace('_', "");
    if int(&digits).is_none_or(|d| d.len() > 4300)
        || (!negative && digits.starts_with('-') && !s.starts_with('-'))
    {
        return Err(false);
    }
    if negative && digits.starts_with('-') {
        return Err(false);
    }
    Ok(if negative {
        format!("-{digits}")
    } else {
        digits
    })
}

async fn metrics(app: &App) -> Result<Response, Fault> {
    let mut out = serde_json::Map::new();
    {
        let stats = app.stats.lock().expect("metrics mutex");
        for (key, s) in stats.iter().filter(|(_, s)| s.count != 0) {
            let mut samples = s.latency.iter().copied().collect::<Vec<_>>();
            samples.sort_unstable_by(f64::total_cmp);
            let n = samples.len();
            let p95 = (n as f64 * 0.95) as usize;
            let round = |f: f64| format!("{f:.1}").parse::<f64>().ok();
            out.insert(key.clone(), json!({"count":s.count,"errors":s.errors,"p50_ms":round(samples[n/2]),"p95_ms":round(samples[if p95 == 0 {n-1} else {p95-1}])}));
        }
    }
    let queue = async {
        let mut queue = serde_json::Map::new();
        for (key, field) in [
            ("orders", "orders_pending"),
            ("orders:processing", "orders_processing"),
            ("orders:failed", "orders_failed"),
        ] {
            let n: i64 = app.cache.run(redis::cmd("LLEN").arg(key)).await?;
            queue.insert(field.to_owned(), json!(n));
        }
        Ok::<_, redis::RedisError>(queue)
    }
    .await;
    out.insert(
        "queue".into(),
        match queue {
            Ok(q) => q.into(),
            Err(e) => json!({"error":cache::message(&e)}),
        },
    );
    json_response(StatusCode::OK, out)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let level = match setting("LOG_LEVEL", "INFO").as_str() {
        "NOTSET" | "DEBUG" | "INFO" => 20,
        "WARN" | "WARNING" => 30,
        "ERROR" => 40,
        "FATAL" | "CRITICAL" => 50,
        _ => return Err("invalid LOG_LEVEL".into()),
    };
    LOG_LEVEL.store(level, Ordering::Relaxed);
    let db = db::Pool::from_env()?;
    let app = Arc::new(App {
        db,
        cache: cache::Cache::new(&env::var("REDIS_URL")?)?,
        receipts: setting("RECEIPTS_DIR", "/data/receipts"),
        stats: Mutex::new(indexmap::IndexMap::new()),
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await?;
    app.db.start();
    log(
        20,
        format_args!(
            "api started pool_max={} db_host={}",
            app.db.max,
            env::var("DB_HOST")?
        ),
    );
    let router = Router::new().fallback(request).with_state(app);
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = async { if let Some(signal) = &mut term { signal.recv().await; } else { std::future::pending::<()>().await; } } => {},
            }
        }).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_path_validation() {
        for (input, value) in [
            ("42", "42"),
            (" +0042.00 ", "42"),
            ("1_2.0", "12"),
            ("0__1", "1"),
            ("-5", "-5"),
        ] {
            assert_eq!(product_id(input), Ok(value.to_owned()));
        }
        for input in ["abc", "1.01", "4e1", "1__2", "1_", "+-1", "٤٢"] {
            assert_eq!(product_id(input), Err(false), "{input}");
        }
        assert_eq!(product_id(&"9".repeat(4301)), Err(true));
    }

    #[test]
    fn method_matching_distinguishes_framework_and_business_routes() {
        let [Some(write), Some(read)] = routes("/cart/alice") else {
            panic!("cart routes missing")
        };
        assert_eq!(write.allow(), "POST");
        assert!(write.matches(&Method::POST));
        assert!(read.matches(&Method::GET));
        assert!(!read.matches(&Method::HEAD));
        assert!(routes("/docs")[0].unwrap().matches(&Method::HEAD));
        assert!(routes("/cart/")[0].is_none());
        assert!(routes("/orders/a/b/receipt")[0].is_none());
    }
}
