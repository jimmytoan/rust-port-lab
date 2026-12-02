mod cache;
mod db;
mod pyjson;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response,
    body::Incoming,
    header::{ALLOW, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue, LOCATION, SERVER},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use indexmap::IndexMap;
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    convert::Infallible,
    env, fmt,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
};
use uuid::Uuid;

const JSON: &str = "application/json";
const PLAIN: &str = "text/plain; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";
type Reply = Response<Full<Bytes>>;
type Outcome = Result<Reply, db::Failure>;
static LOG_LEVEL: AtomicU8 = AtomicU8::new(20);

fn log(level: u8, message: fmt::Arguments<'_>) {
    if level >= LOG_LEVEL.load(Ordering::Relaxed) {
        let label = match level {
            0..=10 => "DEBUG",
            11..=20 => "INFO",
            21..=30 => "WARNING",
            _ => "ERROR",
        };
        eprintln!(
            "{} {label} api {message}",
            httpdate::fmt_http_date(std::time::SystemTime::now())
        );
    }
}

#[derive(Default)]
struct Samples {
    count: u64,
    errors: u64,
    millis: VecDeque<f64>,
}
struct Metrics {
    stats: IndexMap<String, Samples>,
    order: Vec<String>,
}
impl Metrics {
    fn record(&mut self, route: &str, result: &Outcome, elapsed: f64) {
        let sample = if let Some(s) = self.stats.get_mut(route) {
            s
        } else {
            self.stats.entry(route.to_owned()).or_default()
        };
        match result {
            Ok(r) => {
                if sample.count == 0 {
                    self.order.push(route.to_owned());
                }
                sample.count += 1;
                if sample.millis.len() == 500 {
                    sample.millis.pop_front();
                }
                sample.millis.push_back(elapsed);
                if r.status().is_server_error() {
                    sample.errors += 1;
                }
            }
            Err(_) => sample.errors += 1,
        }
    }
    fn snapshot(&self) -> serde_json::Map<String, Value> {
        self.order.iter().map(|key| {
            let s = &self.stats[key];
            let mut vals: Vec<_> = s.millis.iter().copied().collect();
            vals.sort_unstable_by(f64::total_cmp);
            let n = vals.len();
            let round = |i| format!("{:.1}", vals[i]).parse::<f64>().unwrap_or_default();
            (key.clone(), json!({"count":s.count,"errors":s.errors,"p50_ms":round(n/2),"p95_ms":round(((n as f64 * 0.95) as usize + n - 1) % n)}))
        }).collect()
    }
}
struct App {
    db: Arc<db::Pool>,
    cache: cache::Cache,
    receipts: PathBuf,
    metrics: Mutex<Metrics>,
    sync_handlers: Semaphore,
}

fn body(status: u16, mime: Option<&'static str>, data: impl Into<Bytes>) -> Reply {
    let data = data.into();
    let mut builder = Response::builder()
        .status(status)
        .header(CONTENT_LENGTH, data.len())
        .header(SERVER, "uvicorn");
    if let Some(mime) = mime {
        builder = builder.header(CONTENT_TYPE, mime);
    }
    builder
        .body(Full::new(data))
        .expect("static response metadata")
}
fn json_response(status: u16, v: &impl serde::Serialize) -> Outcome {
    Ok(body(status, Some(JSON), serde_json::to_vec(v)?))
}
fn detail(status: u16, message: &'static str) -> Reply {
    body(status, Some(JSON), format!(r#"{{"detail":"{message}"}}"#))
}
fn cache_error(e: cache::CacheError<'_>) -> Outcome {
    if e.is_server_response() {
        log(40, format_args!("redis error: {e}"));
        Ok(body(500, Some(JSON), r#"{"error":"cache error"}"#))
    } else {
        Err(e.to_string().into())
    }
}
fn busy() -> Outcome {
    log(40, format_args!("database pool checkout timed out"));
    Ok(body(503, Some(JSON), r#"{"error":"database busy"}"#))
}

#[derive(Clone, Copy)]
enum Route<'a> {
    Health,
    Metrics,
    Products,
    Product(&'a str),
    AddCart(&'a str),
    GetCart(&'a str),
    Order,
    Receipt(&'a str),
    Static(&'static [u8], &'static str),
}
struct Match<'a> {
    first: Route<'a>,
    other: Option<Route<'a>>,
}
fn routes(path: &str) -> Option<Match<'_>> {
    use Route::*;
    let mut other = None;
    let first = match path {
        "/health" => Health,
        "/metrics" => Metrics,
        "/products" => Products,
        "/orders" => Order,
        "/docs" => Static(include_bytes!("../assets/docs"), HTML),
        "/docs/oauth2-redirect" => Static(include_bytes!("../assets/docs-oauth2-redirect"), HTML),
        "/redoc" => Static(include_bytes!("../assets/redoc"), HTML),
        "/openapi.json" => Static(include_bytes!("../assets/openapi.json"), JSON),
        _ => {
            let mut parts = path.strip_prefix('/')?.split('/');
            let prefix = parts.next()?;
            let id = parts.next().filter(|p| !p.is_empty())?;
            match (prefix, parts.next(), parts.next()) {
                ("products", None, None) => Product(id),
                ("cart", None, None) => {
                    other = Some(GetCart(id));
                    AddCart(id)
                }
                ("orders", Some("receipt"), None) => Receipt(id),
                _ => return None,
            }
        }
    };
    Some(Match { first, other })
}
impl Route<'_> {
    fn allows(self, method: &Method) -> bool {
        match self {
            Self::AddCart(_) | Self::Order => method == Method::POST,
            Self::Static(..) => method == Method::GET || method == Method::HEAD,
            _ => method == Method::GET,
        }
    }
    fn allow_header(self) -> &'static str {
        match self {
            Self::AddCart(_) | Self::Order => "POST",
            Self::Static(..) => "HEAD, GET",
            _ => "GET",
        }
    }
}

async fn request(app: Arc<App>, req: Request<Incoming>, local: SocketAddr, peer: IpAddr) -> Reply {
    let start = Instant::now();
    // Uvicorn unquotes the ASGI path before Starlette matches its routes.
    let path = percent_decode_str(req.uri().path())
        .decode_utf8_lossy()
        .into_owned();
    // Starlette's metrics middleware takes its path from URL.path rather
    // than directly from the router scope (urlsplit strips these characters).
    let segment = path
        .split(['?', '#'])
        .next()
        .and_then(|p| p.split('/').nth(1))
        .unwrap_or("");
    let segment = if segment.contains(['\n', '\t', '\r']) {
        segment.replace(['\n', '\t', '\r'], "")
    } else {
        segment.to_owned()
    };
    let segment = if segment.is_empty() { "root" } else { &segment };
    let method = req.method().clone();
    let result = dispatch(&app, req, &path, local, peer).await;
    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
    app.metrics
        .lock()
        .unwrap()
        .record(segment, &result, elapsed);
    match result {
        Ok(response) => {
            log(
                20,
                format_args!(
                    "{method} {path} {} {elapsed:.0}ms",
                    response.status().as_u16()
                ),
            );
            response
        }
        Err(e) => {
            log(40, format_args!("unhandled error: {e}"));
            let mut r = body(500, Some(JSON), r#"{"error":"internal error"}"#);
            r.headers_mut()
                .insert(CONNECTION, HeaderValue::from_static("close"));
            r
        }
    }
}

async fn dispatch(
    app: &App,
    req: Request<Incoming>,
    path: &str,
    local: SocketAddr,
    peer: IpAddr,
) -> Outcome {
    let Some(m) = routes(path) else {
        if path != "/" && path.ends_with('/') {
            let trimmed = path.trim_end_matches('/');
            if routes(trimmed).is_some() {
                let scheme = if peer.to_string() == "127.0.0.1" {
                    req.headers()
                        .get("x-forwarded-proto")
                        .and_then(|h| h.to_str().ok())
                        .filter(|p| matches!(*p, "http" | "https"))
                        .unwrap_or("http")
                } else {
                    "http"
                };
                let host = req
                    .headers()
                    .get("host")
                    .map(|h| h.as_bytes().iter().map(|b| *b as char).collect::<String>())
                    .unwrap_or_else(|| local.to_string());
                let mut location = format!("{scheme}://{host}{trimmed}");
                if let Some(q) = req.uri().query().filter(|q| !q.is_empty()) {
                    location.push('?');
                    location.push_str(q);
                }
                let mut out = String::new();
                use fmt::Write;
                for b in location.bytes() {
                    if b.is_ascii_alphanumeric() || b"-._~:/%#?=@[]!$&'()*+,;".contains(&b) {
                        out.push(b as char);
                    } else {
                        write!(out, "%{b:02X}")?;
                    }
                }
                let mut response = body(307, None, Bytes::new());
                response
                    .headers_mut()
                    .insert(LOCATION, HeaderValue::from_str(&out)?);
                return Ok(response);
            }
        }
        return Ok(detail(404, "Not Found"));
    };
    let route = if m.first.allows(req.method()) {
        m.first
    } else if let Some(other) = m.other.filter(|r| r.allows(req.method())) {
        other
    } else {
        let mut r = detail(405, "Method Not Allowed");
        r.headers_mut()
            .insert(ALLOW, HeaderValue::from_static(m.first.allow_header()));
        return Ok(r);
    };
    // FastAPI's synchronous route functions share AnyIO's 40 thread tokens.
    let _permit = if matches!(
        route,
        Route::AddCart(_) | Route::Order | Route::Static(..) | Route::Product(_)
    ) {
        None
    } else {
        Some(app.sync_handlers.acquire().await?)
    };
    match route {
        Route::Health => Ok(body(200, Some(JSON), r#"{"status":"ok"}"#)),
        Route::Static(contents, mime) => {
            let mut response = body(200, Some(mime), contents);
            if req.method() == Method::HEAD {
                *response.body_mut() = Full::new(Bytes::new());
            }
            Ok(response)
        }
        Route::Products => {
            let category = url::form_urlencoded::parse(req.uri().query().unwrap_or("").as_bytes())
                .filter_map(|(key, value)| (key == "category").then_some(value))
                .last();
            let Some(db) = app.db.get().await else {
                return busy();
            };
            json_response(200, &db.list(category.as_deref().unwrap_or("cat-1")).await?)
        }
        Route::Product(pid) => {
            let id = match product_id(pid) {
                Ok(id) => id,
                Err(large) => {
                    let (kind, msg) = if large {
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
                    return json_response(
                        422,
                        &json!({"detail":[{"type":kind,"loc":["path","pid"],"msg":msg,"input":pid}]}),
                    );
                }
            };
            let _permit = app.sync_handlers.acquire().await?;
            let Some(db) = app.db.get().await else {
                return busy();
            };
            match db.item(&id).await? {
                Some(product) => json_response(200, &product),
                None => Ok(detail(404, "Not Found")),
            }
        }
        Route::GetCart(user) => {
            let fields: Vec<(String, String)> = match app
                .cache
                .command(redis::cmd("HGETALL").arg(format!("cart:{user}")), true)
                .await
            {
                Ok(fields) => fields,
                Err(e) => return cache_error(e),
            };
            let mut parsed = IndexMap::with_capacity(fields.len());
            for (k, v) in fields {
                parsed.insert(k.into(), pyjson::parse_text(&v)?);
            }
            Ok(body(
                200,
                Some(JSON),
                pyjson::Value::Object(parsed).dumps(false)?,
            ))
        }
        Route::AddCart(user) => {
            let bytes = req.into_body().collect().await?.to_bytes();
            let mut value = pyjson::parse(&bytes)?;
            let data = value.dumps(true)?;
            let field = value.remove("product_id")?.field_name()?;
            if let Err(e) = app
                .cache
                .set_cart(&format!("cart:{user}"), &field, &data)
                .await
            {
                return cache_error(e);
            }
            Ok(body(200, Some(JSON), r#"{"ok":true}"#))
        }
        Route::Order => {
            let bytes = req.into_body().collect().await?.to_bytes();
            let mut value = pyjson::parse(&bytes)?;
            let id = Uuid::new_v4().to_string();
            let order = pyjson::Value::Object(IndexMap::from([
                ("id".into(), pyjson::Value::String(id.clone().into())),
                ("user_id".into(), value.remove("user_id")?),
                ("items".into(), value.remove("items")?),
            ]));
            if let Err(e) = app
                .cache
                .command::<()>(
                    redis::cmd("LPUSH").arg("orders").arg(order.dumps(true)?),
                    false,
                )
                .await
            {
                return cache_error(e);
            }
            json_response(202, &json!({"id":id,"status":"queued"}))
        }
        Route::Receipt(oid) => {
            let path = app.receipts.join(format!("{oid}.txt"));
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(detail(404, "receipt not ready"));
            }
            let contents = tokio::fs::read_to_string(path).await?;
            let text = if contents.contains('\r') {
                contents.replace("\r\n", "\n").replace('\r', "\n")
            } else {
                contents
            };
            Ok(body(200, Some(PLAIN), text))
        }
        Route::Metrics => {
            let mut stats = app.metrics.lock().unwrap().snapshot();
            let mut queue = serde_json::Map::new();
            for (label, key) in [
                ("orders_pending", "orders"),
                ("orders_processing", "orders:processing"),
                ("orders_failed", "orders:failed"),
            ] {
                match app
                    .cache
                    .command::<u64>(redis::cmd("LLEN").arg(key), true)
                    .await
                {
                    Ok(n) => {
                        queue.insert(label.into(), json!(n));
                    }
                    Err(e) => {
                        queue.clear();
                        queue.insert("error".into(), json!(e.to_string()));
                        break;
                    }
                }
            }
            stats.insert("queue".into(), Value::Object(queue));
            json_response(200, &stats)
        }
    }
}

fn product_id(pid: &str) -> Result<String, bool> {
    let s = pid.trim();
    let negative = s.starts_with('-');
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let int = match s.split_once('.') {
        Some((n, fraction)) if !fraction.is_empty() && fraction.bytes().all(|b| b == b'0') => n,
        Some(_) => return Err(false),
        None => s,
    };
    let bytes = int.as_bytes();
    if bytes.is_empty()
        || bytes.iter().enumerate().any(|(i, b)| {
            !b.is_ascii_digit()
                && !(*b == b'_'
                    && i > 0
                    && bytes[i - 1].is_ascii_digit()
                    && bytes.get(i + 1).is_some_and(u8::is_ascii_digit))
        })
    {
        return Err(false);
    }
    let digits: String = int.chars().filter(|c| *c != '_').collect();
    let trimmed = digits.trim_start_matches('0');
    if trimmed.len() > 4300 {
        return Err(true);
    }
    Ok(if trimmed.is_empty() {
        "0".into()
    } else if negative {
        format!("-{trimmed}")
    } else {
        trimmed.into()
    })
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), db::Failure> {
    let level = match env::var("LOG_LEVEL").as_deref().unwrap_or("INFO") {
        "NOTSET" => 0,
        "DEBUG" => 10,
        "INFO" => 20,
        "WARN" | "WARNING" => 30,
        "ERROR" => 40,
        "FATAL" | "CRITICAL" => 50,
        _ => return Err("invalid LOG_LEVEL".into()),
    };
    LOG_LEVEL.store(level, Ordering::Relaxed);
    let app = Arc::new(App {
        db: db::Pool::new()?,
        cache: cache::Cache::new()?,
        receipts: PathBuf::from(
            env::var("RECEIPTS_DIR").unwrap_or_else(|_| "/data/receipts".into()),
        ),
        metrics: Mutex::new(Metrics {
            stats: IndexMap::new(),
            order: Vec::new(),
        }),
        sync_handlers: Semaphore::new(40),
    });
    let listener = TcpListener::bind("0.0.0.0:8000").await?;
    log(20, format_args!("api started on port 8000"));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let stop = async {
        tokio::select! { _ = sigterm.recv() => (), _ = tokio::signal::ctrl_c() => () }
    };
    tokio::pin!(stop);
    loop {
        let (socket, peer) =
            tokio::select! { result = listener.accept() => result?, _ = &mut stop => break };
        let local = socket.local_addr()?;
        let _ = socket.set_nodelay(true);
        let app = app.clone();
        let mut stop = shutdown_rx.clone();
        tokio::spawn(async move {
            let connection = http1::Builder::new().timer(TokioTimer::new()).header_read_timeout(Duration::from_secs(30))
                .serve_connection(TokioIo::new(socket), service_fn(move |req| {
                    let app = app.clone();
                    async move { Ok::<_, Infallible>(request(app, req, local, peer.ip()).await) }
                }));
            tokio::pin!(connection);
            tokio::select! {
                _ = &mut connection => (),
                _ = stop.changed() => { connection.as_mut().graceful_shutdown(); let _ = connection.await; }
            }
        });
    }
    let _ = shutdown_tx.send(true);
    drop(shutdown_rx);
    shutdown_tx.closed().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_path_validation_does_not_require_a_machine_integer() {
        assert_eq!(product_id(" -01_2.00 "), Ok("-12".into()));
        assert_eq!(
            product_id("999999999999999999999999"),
            Ok("999999999999999999999999".into())
        );
        assert_eq!(product_id(&"9".repeat(4301)), Err(true));
        for invalid in ["1e2", "1.", "1__2", "٠١", "1.0_0"] {
            assert_eq!(product_id(invalid), Err(false));
        }
    }

    #[test]
    fn metrics_only_report_routes_with_completed_responses() {
        let mut m = Metrics {
            stats: IndexMap::new(),
            order: Vec::new(),
        };
        let unhandled = Err("unhandled".into());
        m.record("cart", &unhandled, 4.0);
        assert!(m.snapshot().is_empty());
        for i in 0..=500 {
            m.record("cart", &Ok(body(500, None, "")), i as f64);
        }
        assert_eq!(
            m.snapshot()["cart"],
            json!({"count":501,"errors":502,"p50_ms":251.0,"p95_ms":475.0})
        );
        m.record("root", &Ok(body(404, None, "")), 2.34);
        assert_eq!(m.snapshot()["root"]["p95_ms"], json!(2.3));
    }
}
