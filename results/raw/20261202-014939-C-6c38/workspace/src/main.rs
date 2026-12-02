mod cache;
mod db;
mod pyjson;

use bytes::Bytes;
use cache::Cache;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response,
    body::Incoming,
    header::{self, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use indexmap::IndexMap;
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    env,
    fmt::Display,
    net::IpAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Semaphore};
use uuid::Uuid;

const JSON: &str = "application/json";
const HTML: &str = "text/html; charset=utf-8";
const PLAIN: &str = "text/plain; charset=utf-8";
type Reply = Response<Full<Bytes>>;

struct App {
    pool: Arc<db::Pool>,
    pool_max: usize,
    pool_wait: f64,
    cache: Cache,
    receipts: PathBuf,
    metrics: Mutex<Metrics>,
    sync_slots: Semaphore,
}

#[derive(Default)]
struct Metrics {
    samples: IndexMap<String, VecDeque<f64>>,
    counts: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

#[derive(Debug)]
enum ApiError {
    DbBusy,
    Cache(String),
    Internal(String),
}
impl ApiError {
    fn internal(e: impl Display) -> Self {
        Self::Internal(e.to_string())
    }
}
impl From<tokio_postgres::Error> for ApiError {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::internal(e)
    }
}
impl From<std::io::Error> for ApiError {
    fn from(e: std::io::Error) -> Self {
        Self::internal(e)
    }
}
impl From<pyjson::Invalid> for ApiError {
    fn from(e: pyjson::Invalid) -> Self {
        Self::internal(e)
    }
}

static LOG_LEVEL: AtomicU8 = AtomicU8::new(20);
fn log(level: u8, message: &str) {
    if level >= LOG_LEVEL.load(Ordering::Relaxed) {
        eprintln!(
            "{} {} api {message}",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f"),
            match level {
                20 => "INFO",
                30 => "WARNING",
                _ => "ERROR",
            }
        );
    }
}

fn reply(status: u16, content_type: Option<&'static str>, payload: impl Into<Bytes>) -> Reply {
    let bytes = payload.into();
    let mut res = Response::builder()
        .status(status)
        .header(header::SERVER, "uvicorn")
        .header(header::CONTENT_LENGTH, bytes.len());
    if let Some(media) = content_type {
        res = res.header(header::CONTENT_TYPE, media);
    }
    res.body(Full::new(bytes))
        .expect("constant response headers and status")
}
fn json_reply(status: u16, body: Value) -> Reply {
    reply(status, Some(JSON), body.to_string())
}
fn detail(status: u16, msg: &str) -> Reply {
    json_reply(status, json!({"detail":msg}))
}

async fn serve(
    app: Arc<App>,
    request: Request<Incoming>,
    peer: IpAddr,
) -> Result<Reply, Infallible> {
    let started = Instant::now();
    let path = percent_decode_str(request.uri().path()).decode_utf8_lossy();
    let path = path.into_owned();
    // Starlette builds request.url from the decoded ASGI path, then urlsplit
    // separates any query/fragment (also if they originated in the path).
    let url_path = path
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .replace(['\r', '\n', '\t'], "");
    let bucket = match url_path.split('/').nth(1) {
        Some(s) if !s.is_empty() => s,
        _ => "root",
    };
    let method = request.method().clone();
    let result = dispatch(&app, request, &path, peer).await;
    let (mut res, unhandled) = match result {
        Ok(r) => (r, false),
        Err(ApiError::DbBusy) => {
            log(
                40,
                &format!(
                    "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    app.pool_wait, app.pool_max
                ),
            );
            (json_reply(503, json!({"error":"database busy"})), false)
        }
        Err(ApiError::Cache(e)) => {
            log(40, &format!("redis error: {e}"));
            (json_reply(500, json!({"error":"cache error"})), false)
        }
        Err(ApiError::Internal(e)) => {
            log(40, &format!("unhandled error: {e}"));
            let mut response = json_reply(500, json!({"error":"internal error"}));
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
            (response, true)
        }
    };
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    {
        let mut metrics = app.metrics.lock().unwrap();
        if res.status().is_server_error() {
            *metrics.errors.entry(bucket.into()).or_default() += 1;
        }
        if !unhandled {
            *metrics.counts.entry(bucket.into()).or_default() += 1;
            let samples = metrics.samples.entry(bucket.into()).or_default();
            if samples.len() == 500 {
                samples.pop_front();
            }
            samples.push_back(ms);
        }
    }
    if !unhandled {
        log(
            20,
            &format!("{method} {url_path} {} {ms:.0}ms", res.status().as_u16()),
        );
    }
    if method == Method::HEAD {
        *res.body_mut() = Full::new(Bytes::new());
    }
    Ok(res)
}

#[derive(Clone, Copy)]
enum Route<'a> {
    OpenApi,
    Docs,
    DocsRedirect,
    Redoc,
    Health,
    Metrics,
    Products,
    Product(&'a str),
    Cart(&'a str),
    Orders,
    Receipt(&'a str),
}
impl<'a> Route<'a> {
    fn matches(path: &'a str) -> Option<Self> {
        match path {
            "/openapi.json" => Some(Self::OpenApi),
            "/docs" => Some(Self::Docs),
            "/docs/oauth2-redirect" => Some(Self::DocsRedirect),
            "/redoc" => Some(Self::Redoc),
            "/health" => Some(Self::Health),
            "/metrics" => Some(Self::Metrics),
            "/products" => Some(Self::Products),
            "/orders" => Some(Self::Orders),
            _ => {
                let mut parts = path.strip_prefix('/')?.split('/');
                let base = parts.next()?;
                let id = parts.next().filter(|p| !p.is_empty())?;
                match (base, parts.next(), parts.next()) {
                    ("products", None, None) => Some(Self::Product(id)),
                    ("cart", None, None) => Some(Self::Cart(id)),
                    ("orders", Some("receipt"), None) => Some(Self::Receipt(id)),
                    _ => None,
                }
            }
        }
    }

    fn builtin(self) -> bool {
        matches!(
            self,
            Self::OpenApi | Self::Docs | Self::DocsRedirect | Self::Redoc
        )
    }
    fn allows(self, method: &Method) -> bool {
        match self {
            Self::Orders => *method == Method::POST,
            Self::Cart(_) => *method == Method::POST || *method == Method::GET,
            r if r.builtin() => *method == Method::GET || *method == Method::HEAD,
            _ => *method == Method::GET,
        }
    }
    fn allow(self) -> &'static str {
        match self {
            Self::Cart(_) | Self::Orders => "POST",
            r if r.builtin() => "GET, HEAD",
            _ => "GET",
        }
    }
}

async fn dispatch(
    app: &App,
    req: Request<Incoming>,
    path: &str,
    peer: IpAddr,
) -> Result<Reply, ApiError> {
    let Some(route) = Route::matches(path) else {
        if path != "/" && path.ends_with('/') {
            let alternate = path.trim_end_matches('/');
            if Route::matches(alternate).is_some() {
                return redirect(&req, alternate, peer);
            }
        }
        return Ok(detail(404, "Not Found"));
    };
    if !route.allows(req.method()) {
        let mut res = detail(405, "Method Not Allowed");
        res.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static(route.allow()));
        return Ok(res);
    }
    if route.builtin() {
        let (media, body) = match route {
            Route::OpenApi => (JSON, include_str!("../assets/openapi.json")),
            Route::Docs => (HTML, include_str!("../assets/docs")),
            Route::DocsRedirect => (HTML, include_str!("../assets/oauth2-redirect")),
            Route::Redoc => (HTML, include_str!("../assets/redoc")),
            _ => unreachable!(),
        };
        return Ok(reply(200, Some(media), body));
    }
    if req.method() == Method::POST {
        let body = pyjson::from_bytes(
            &req.into_body()
                .collect()
                .await
                .map_err(ApiError::internal)?
                .to_bytes(),
        )?;
        let _guard = app.cache.writes.lock().await;
        return match route {
            Route::Cart(user) => {
                let key = format!("cart:{user}");
                let product_id = body.field("product_id")?.redis_field()?;
                app.cache
                    .command::<i64>(
                        redis::cmd("HSET")
                            .arg(&key)
                            .arg(product_id)
                            .arg(body.dumps()),
                    )
                    .await?;
                app.cache
                    .command::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600))
                    .await?;
                Ok(json_reply(200, json!({"ok":true})))
            }
            Route::Orders => {
                let id = Uuid::new_v4().to_string();
                let order = pyjson::Value::Object(IndexMap::from([
                    (pyjson::text("id"), pyjson::Value::Text(pyjson::text(&id))),
                    (pyjson::text("user_id"), body.field("user_id")?.clone()),
                    (pyjson::text("items"), body.field("items")?.clone()),
                ]));
                app.cache
                    .command::<i64>(redis::cmd("LPUSH").arg("orders").arg(order.dumps()))
                    .await?;
                Ok(json_reply(202, json!({"id":id,"status":"queued"})))
            }
            _ => unreachable!(),
        };
    }
    let parsed_pid = if let Route::Product(pid) = route {
        match parse_pid(pid) {
            Ok(pid) => Some(pid),
            Err(too_big) => return Ok(validation(pid, too_big)),
        }
    } else {
        None
    };
    let _slot = app.sync_slots.acquire().await.map_err(ApiError::internal)?;
    match route {
        Route::Health => Ok(json_reply(200, json!({"status":"ok"}))),
        Route::Metrics => Ok(json_reply(200, metrics(app).await)),
        Route::Products => {
            let category =
                url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
                    .filter_map(|(k, v)| (k == "category").then_some(v))
                    .last();
            Ok(json_reply(
                200,
                app.pool
                    .products(category.as_deref().unwrap_or("cat-1"))
                    .await?,
            ))
        }
        Route::Product(_) => match app
            .pool
            .product(parsed_pid.as_deref().expect("validated product id"))
            .await?
        {
            Some(row) => Ok(json_reply(200, row)),
            None => Ok(detail(404, "Not Found")),
        },
        Route::Cart(user) => {
            let pairs: Vec<(String, String)> = app
                .cache
                .command(redis::cmd("HGETALL").arg(format!("cart:{user}")))
                .await?;
            let items = pairs
                .into_iter()
                .map(|(key, value)| Ok((pyjson::text(&key), pyjson::from_str(&value)?)))
                .collect::<Result<_, pyjson::Invalid>>()?;
            Ok(reply(200, Some(JSON), pyjson::Value::Object(items).http()?))
        }
        Route::Receipt(oid) => {
            let path = app.receipts.join(format!("{oid}.txt"));
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(detail(404, "receipt not ready"));
            }
            let body = tokio::fs::read_to_string(&path)
                .await?
                .replace("\r\n", "\n")
                .replace('\r', "\n");
            Ok(reply(200, Some(PLAIN), body))
        }
        _ => unreachable!(),
    }
}

fn redirect(req: &Request<Incoming>, path: &str, peer: IpAddr) -> Result<Reply, ApiError> {
    let get = |h| req.headers().get(h).and_then(|v| v.to_str().ok());
    let scheme = if peer.is_loopback() && get("x-forwarded-proto").map(str::trim) == Some("https") {
        "https"
    } else {
        "http"
    };
    let mut url = format!(
        "{scheme}://{}{path}",
        get("host").unwrap_or("127.0.0.1:8000")
    );
    if let Some(query) = req.uri().query().filter(|q| !q.is_empty()) {
        url.push('?');
        url.push_str(query);
    }
    let mut location = String::with_capacity(url.len());
    for b in url.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~:/%#?=@[]!$&'()*+,;".contains(&b) {
            location.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(location, "%{b:02X}");
        }
    }
    let mut response = reply(307, None, Bytes::new());
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location).map_err(ApiError::internal)?,
    );
    Ok(response)
}

fn parse_pid(value: &str) -> Result<String, bool> {
    let value = value.trim();
    let (sign, value) = match value.as_bytes().first() {
        Some(b'-') => ("-", &value[1..]),
        Some(b'+') => ("", &value[1..]),
        _ => ("", value),
    };
    let (before, after) = value.split_once('.').unwrap_or((value, "0"));
    if after.is_empty()
        || !after.bytes().all(|b| b == b'0')
        || before.is_empty()
        || !before
            .split('_')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(false);
    }
    let digits = before.replace('_', "");
    let digits = digits.trim_start_matches('0');
    if digits.len() > 4300 {
        return Err(true);
    }
    Ok(if digits.is_empty() {
        "0".into()
    } else {
        format!("{sign}{digits}")
    })
}
fn validation(pid: &str, too_big: bool) -> Reply {
    let (ty, msg) = if too_big {
        (
            "int_parsing_size",
            "Unable to parse input string as an integer, exceeded maximum size",
        )
    } else {
        (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
        )
    };
    json_reply(
        422,
        json!({"detail":[{"type":ty,"loc":["path","pid"],"msg":msg,"input":pid}]}),
    )
}

async fn metrics(app: &App) -> Value {
    let mut out = {
        let m = app.metrics.lock().unwrap();
        let mut out = serde_json::Map::new();
        for (route, samples) in &m.samples {
            let mut s: Vec<_> = samples.iter().copied().collect();
            s.sort_by(f64::total_cmp);
            let round = |n| format!("{n:.1}").parse::<f64>().ok();
            let n = s.len();
            out.insert(route.clone(), json!({
                "count":m.counts.get(route).copied().unwrap_or(0), "errors":m.errors.get(route).copied().unwrap_or(0),
                "p50_ms": s.get(n/2).and_then(|&x| round(x)),
                "p95_ms": s.get((n*95/100).checked_sub(1).unwrap_or(n.saturating_sub(1))).and_then(|&x| round(x)),
            }));
        }
        out
    };
    let mut queue = serde_json::Map::new();
    for (field, key) in [
        ("orders_pending", "orders"),
        ("orders_processing", "orders:processing"),
        ("orders_failed", "orders:failed"),
    ] {
        match app.cache.command::<i64>(redis::cmd("LLEN").arg(key)).await {
            Ok(len) => {
                queue.insert(field.into(), json!(len));
            }
            Err(e) => {
                queue.clear();
                queue.insert("error".into(), json!(app.cache.message(&e)));
                break;
            }
        }
    }
    out.insert("queue".into(), Value::Object(queue));
    Value::Object(out)
}

// Uvicorn keeps an idle HTTP/1 connection alive for five seconds after a
// response, but does not time out an in-flight handler.
async fn close_idle(mut activity: tokio::sync::watch::Receiver<Option<tokio::time::Instant>>) {
    loop {
        let deadline = *activity.borrow_and_update();
        if let Some(deadline) = deadline {
            tokio::select! {
                biased;
                changed = activity.changed() => if changed.is_err() { return; },
                _ = tokio::time::sleep_until(deadline) => return,
            }
        } else if activity.changed().await.is_err() {
            return;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let get = |key, fallback: &str| env::var(key).unwrap_or_else(|_| fallback.into());
    let log_level = get("LOG_LEVEL", "INFO");
    LOG_LEVEL.store(
        match log_level.as_str() {
            "CRITICAL" | "FATAL" => 50,
            "ERROR" => 40,
            "WARNING" | "WARN" => 30,
            "INFO" => 20,
            "DEBUG" => 10,
            "NOTSET" => 0,
            _ => return Err(format!("unknown LOG_LEVEL: {log_level}").into()),
        },
        Ordering::Relaxed,
    );
    let host = env::var("DB_HOST")?;
    let pool_max = get("DB_POOL_MAX", "10").parse()?;
    if pool_max == 0 {
        return Err("DB_POOL_MAX must be at least 1".into());
    }
    let pool_wait: f64 = get("DB_POOL_TIMEOUT", "3").parse()?;
    let wait = Duration::try_from_secs_f64(if pool_wait < 0.0 { 0.0 } else { pool_wait })?;
    let mut db_config = tokio_postgres::Config::new();
    db_config
        .host(&host)
        .port(get("DB_PORT", "5432").parse()?)
        .dbname(&env::var("DB_NAME")?)
        .user(&env::var("DB_USER")?)
        .password(env::var("DB_PASSWORD")?)
        .connect_timeout(Duration::from_secs(2));
    let client = redis::Client::open(env::var("REDIS_URL")?)?;
    let app = Arc::new(App {
        pool: db::Pool::open(db_config, pool_max, wait),
        pool_max,
        pool_wait,
        cache: Cache::new(client),
        receipts: get("RECEIPTS_DIR", "/data/receipts").into(),
        metrics: Mutex::default(),
        sync_slots: Semaphore::new(40),
    });
    log(
        20,
        &format!("api started pool_max={pool_max} db_host={host}"),
    );
    let listener = TcpListener::bind("0.0.0.0:8000").await?;
    loop {
        let (socket, peer) = listener.accept().await?;
        let _ = socket.set_nodelay(true);
        let app = Arc::clone(&app);
        tokio::spawn(async move {
            let (activity, idle) = tokio::sync::watch::channel(None);
            let connection = http1::Builder::new().serve_connection(
                TokioIo::new(socket),
                service_fn(move |req| {
                    let app = app.clone();
                    let activity = activity.clone();
                    async move {
                        activity.send_replace(None);
                        let result = serve(app, req, peer.ip()).await;
                        activity.send_replace(Some(
                            tokio::time::Instant::now() + Duration::from_secs(5),
                        ));
                        result
                    }
                }),
            );
            tokio::select! { _ = connection => {}, _ = close_idle(idle) => {} }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coerces_path_integer_without_rounding_through_float() {
        for (input, expected) in [
            (" +001_2.000\u{a0}", "12"),
            ("-0.0", "0"),
            ("9223372036854775808", "9223372036854775808"),
        ] {
            assert_eq!(parse_pid(input).unwrap(), expected);
        }
        for input in ["1e0", "1__2", "1.01", ".0", "1.", "１"] {
            assert_eq!(parse_pid(input), Err(false));
        }
        assert_eq!(parse_pid(&"9".repeat(4301)), Err(true));
    }

    #[test]
    fn cart_allow_is_the_first_matching_route() {
        let route = Route::matches("/cart/alice").unwrap();
        assert!(route.allows(&Method::GET));
        assert!(!route.allows(&Method::HEAD));
        assert_eq!(route.allow(), "POST");
    }
}
