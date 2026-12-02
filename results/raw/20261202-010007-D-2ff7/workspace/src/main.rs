mod cache;
mod db;
mod python_json;

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    response::Response,
};
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value, json};
use std::{
    collections::VecDeque,
    env, fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::{Instant, SystemTime},
};

static LOG_LEVEL: AtomicU8 = AtomicU8::new(20);
fn log(level: u8, msg: fmt::Arguments<'_>) {
    if LOG_LEVEL.load(Ordering::Relaxed) <= level {
        let name = match level {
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

#[derive(Debug)]
enum ApiError {
    PoolTimeout,
    Cache,
    Internal,
}
impl ApiError {
    fn internal(error: impl fmt::Display) -> Self {
        log(40, format_args!("unhandled error: {error}"));
        Self::Internal
    }
}
type ResultResponse = Result<Response, ApiError>;

struct App {
    db: Arc<db::Pool>,
    cache: cache::Cache,
    receipts_dir: PathBuf,
    stats: Mutex<Vec<(String, Stats)>>,
    sync_slots: tokio::sync::Semaphore,
}
#[derive(Default)]
struct Stats {
    count: u64,
    errors: u64,
    samples: VecDeque<f64>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
        db: db::Pool::from_env()?,
        cache: cache::Cache::from_env()?,
        receipts_dir: env::var_os("RECEIPTS_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| "/data/receipts".into()),
        stats: Mutex::default(),
        sync_slots: tokio::sync::Semaphore::new(40),
    });
    app.db.start();
    log(
        20,
        format_args!(
            "api started pool_max={} db_host={}",
            env::var("DB_POOL_MAX").unwrap_or_else(|_| "10".into()),
            env::var("DB_HOST")?
        ),
    );
    let router = Router::new().fallback(handle).with_state(app);
    axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8000").await?, router)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

async fn shutdown() {
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! { _ = terminate => {}, _ = tokio::signal::ctrl_c() => {} }
}

async fn handle(State(app): State<Arc<App>>, req: Request) -> Response {
    let start = Instant::now();
    let path = percent_decode_str(req.uri().path())
        .decode_utf8_lossy()
        .into_owned();
    let route = path
        .split('/')
        .nth(1)
        .filter(|s| !s.is_empty())
        .unwrap_or("root");
    let method = req.method().clone();
    let (mut response, counted) = match dispatch(&app, &path, req).await {
        Ok(res) => (res, true),
        Err(ApiError::PoolTimeout) => (raw_json(503, r#"{"error":"database busy"}"#), true),
        Err(ApiError::Cache) => (raw_json(500, r#"{"error":"cache error"}"#), true),
        Err(ApiError::Internal) => (raw_json(500, r#"{"error":"internal error"}"#), false),
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut all = app.stats.lock().unwrap();
        let existing = all.iter().position(|(k, _)| k == route);
        let stats = if let Some(i) = existing {
            if counted && all[i].1.samples.is_empty() {
                let entry = all.remove(i);
                all.push(entry);
                &mut all.last_mut().unwrap().1
            } else {
                &mut all[i].1
            }
        } else {
            all.push((route.to_owned(), Stats::default()));
            &mut all.last_mut().unwrap().1
        };
        if counted {
            stats.count += 1;
            if stats.samples.len() == 500 {
                stats.samples.pop_front();
            }
            stats.samples.push_back(ms);
        }
        if response.status().is_server_error() {
            stats.errors += 1;
        }
    }
    if counted {
        log(
            20,
            format_args!("{method} {path} {} {ms:.0}ms", response.status().as_u16()),
        );
    }
    if !counted {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
        .headers_mut()
        .insert(header::SERVER, HeaderValue::from_static("uvicorn"));
    response.headers_mut().insert(
        header::DATE,
        HeaderValue::from_str(&httpdate::fmt_http_date(SystemTime::now())).expect("HTTP date"),
    );
    response
}

#[derive(Clone, Copy)]
enum Route<'a> {
    Health,
    Metrics,
    Products,
    Product(&'a str),
    Cart(&'a str),
    Order,
    Receipt(&'a str),
    OpenApi,
    Docs,
    OAuth,
    Redoc,
}
impl<'a> Route<'a> {
    fn from_path(path: &'a str) -> Option<Self> {
        Some(match path {
            "/health" => Self::Health,
            "/metrics" => Self::Metrics,
            "/products" => Self::Products,
            "/orders" => Self::Order,
            "/openapi.json" => Self::OpenApi,
            "/docs" => Self::Docs,
            "/docs/oauth2-redirect" => Self::OAuth,
            "/redoc" => Self::Redoc,
            _ => {
                let mut parts = path.strip_prefix('/')?.split('/');
                let first = parts.next()?;
                let arg = parts.next().filter(|s| !s.is_empty())?;
                match (first, parts.next(), parts.next()) {
                    ("products", None, None) => Self::Product(arg),
                    ("cart", None, None) => Self::Cart(arg),
                    ("orders", Some("receipt"), None) => Self::Receipt(arg),
                    _ => return None,
                }
            }
        })
    }
    fn allow(self) -> &'static str {
        match self {
            Self::Cart(_) | Self::Order => "POST",
            Self::OpenApi | Self::Docs | Self::OAuth | Self::Redoc => "GET, HEAD",
            _ => "GET",
        }
    }
    fn accepts(self, method: &Method) -> bool {
        match self.allow() {
            "POST" => {
                *method == Method::POST || matches!(self, Self::Cart(_)) && *method == Method::GET
            }
            "GET, HEAD" => *method == Method::GET || *method == Method::HEAD,
            _ => *method == Method::GET,
        }
    }
}

async fn dispatch(app: &App, path: &str, req: Request) -> ResultResponse {
    let Some(route) = Route::from_path(path) else {
        let alternate = if path != "/" && path.ends_with('/') {
            path.trim_end_matches('/')
        } else {
            path
        };
        if alternate != path && Route::from_path(alternate).is_some() {
            return redirect(alternate, &req);
        }
        return Ok(not_found());
    };
    if !route.accepts(req.method()) {
        let mut response = raw_json(405, r#"{"detail":"Method Not Allowed"}"#);
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static(route.allow()));
        return Ok(response);
    }
    match route {
        Route::Health => {
            let _permit = sync_slot(app).await;
            Ok(raw_json(200, r#"{"status":"ok"}"#))
        }
        Route::Metrics => {
            let _permit = sync_slot(app).await;
            let mut metrics = snapshot(app);
            metrics.insert("queue".into(), app.cache.queue().await);
            json_response(200, &Value::Object(metrics))
        }
        Route::Products => {
            let _permit = sync_slot(app).await;
            let cat = req.uri().query().and_then(|query| {
                form_urlencoded::parse(query.as_bytes())
                    .filter(|(key, _)| key == "category")
                    .last()
                    .map(|(_, v)| v)
            });
            json_response(
                200,
                &app.db.products(cat.as_deref().unwrap_or("cat-1")).await?,
            )
        }
        Route::Product(input) => match path_int(input) {
            Ok(pid) => {
                let _permit = sync_slot(app).await;
                match app.db.product(&pid).await? {
                    Some(product) => json_response(200, &product),
                    None => Ok(not_found()),
                }
            }
            Err((kind, msg)) => json_response(
                422,
                &json!({"detail":[{"type":kind,"loc":["path","pid"],"msg":msg,"input":input}]}),
            ),
        },
        Route::Cart(user) if req.method() == Method::POST => {
            let body = read_json(req).await?;
            app.cache.add(user, &body).await?;
            Ok(raw_json(200, r#"{"ok":true}"#))
        }
        Route::Cart(user) => {
            let _permit = sync_slot(app).await;
            Ok(response(
                200,
                Some("application/json"),
                app.cache.get(user).await?,
            ))
        }
        Route::Order => {
            let body = read_json(req).await?;
            let id = app.cache.order(&body).await?;
            json_response(202, &json!({"id":id,"status":"queued"}))
        }
        Route::Receipt(oid) => {
            let _permit = sync_slot(app).await;
            receipt(&app.receipts_dir, oid).await
        }
        Route::OpenApi => Ok(raw_json(200, include_str!("artifacts/openapi.json"))),
        Route::Docs => Ok(html(include_str!("artifacts/docs.html"))),
        Route::OAuth => Ok(html(include_str!("artifacts/oauth.html"))),
        Route::Redoc => Ok(html(include_str!("artifacts/redoc.html"))),
    }
}

// FastAPI's synchronous endpoints share AnyIO's default thread limiter.
async fn sync_slot(app: &App) -> tokio::sync::SemaphorePermit<'_> {
    app.sync_slots
        .acquire()
        .await
        .expect("limiter never closes")
}

async fn read_json(req: Request) -> Result<python_json::Value, ApiError> {
    let bytes = to_bytes(req.into_body(), usize::MAX)
        .await
        .map_err(ApiError::internal)?;
    python_json::parse(&bytes)
}

fn snapshot(app: &App) -> Map<String, Value> {
    let all = app.stats.lock().unwrap();
    all.iter().filter(|(_, m)| !m.samples.is_empty()).map(|(k, m)| {
        let mut sorted: Vec<_> = m.samples.iter().copied().collect();
        sorted.sort_unstable_by(f64::total_cmp);
        let len = sorted.len();
        let round = |v: f64| format!("{v:.1}").parse::<f64>().expect("rounded time");
        let p95 = (len * 95 / 100).checked_sub(1).unwrap_or(len - 1);
        (k.clone(), json!({"count":m.count, "errors":m.errors, "p50_ms": round(sorted[len / 2]), "p95_ms": round(sorted[p95])}))
    }).collect()
}

fn path_int(input: &str) -> Result<String, (&'static str, &'static str)> {
    const PARSE: (&str, &str) = (
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    );
    const SIZE: (&str, &str) = (
        "int_parsing_size",
        "Unable to parse input string as an integer, exceeded maximum size",
    );
    let text = input.trim();
    let negative = text.starts_with('-');
    let text = text.strip_prefix(['+', '-']).unwrap_or(text);
    let integer = if let Some((integer, frac)) = text.split_once('.') {
        if frac.is_empty() || !frac.bytes().all(|b| b == b'0') {
            return Err(PARSE);
        }
        integer
    } else {
        text
    };
    if !integer
        .split('_')
        .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(PARSE);
    }
    let digits = integer.replace('_', "");
    let digits = digits.trim_start_matches('0');
    if digits.len() > 4300 {
        return Err(SIZE);
    }
    if digits.is_empty() {
        return Ok("0".into());
    }
    Ok(if negative {
        format!("-{digits}")
    } else {
        digits.into()
    })
}

async fn receipt(dir: &Path, oid: &str) -> ResultResponse {
    let path = dir.join(format!("{oid}.txt"));
    if tokio::fs::metadata(&path).await.is_err() {
        return Ok(raw_json(404, r#"{"detail":"receipt not ready"}"#));
    }
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(ApiError::internal)?;
    let text = if text.contains('\r') {
        text.replace("\r\n", "\n").replace('\r', "\n")
    } else {
        text
    };
    Ok(response(200, Some("text/plain; charset=utf-8"), text))
}

fn redirect(path: &str, req: &Request) -> ResultResponse {
    let mut url = format!(
        "http://{}{}",
        req.headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("127.0.0.1:8000"),
        path
    );
    if let Some(q) = req.uri().query().filter(|v| !v.is_empty()) {
        url.push('?');
        url.push_str(q);
    }
    let mut quoted = String::new();
    for b in url.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~:/%#?=@[]!$&'()*+,;".contains(&b) {
            quoted.push(b as char);
        } else {
            use fmt::Write;
            let _ = write!(quoted, "%{b:02X}");
        }
    }
    let mut res = response(307, None, "");
    res.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&quoted).map_err(ApiError::internal)?,
    );
    Ok(res)
}

fn response(
    status: u16,
    content_type: Option<&'static str>,
    text: impl Into<axum::body::Bytes>,
) -> Response {
    let bytes = text.into();
    let mut res = Response::new(Body::from(bytes.clone()));
    *res.status_mut() = StatusCode::from_u16(status).expect("known status");
    res.headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from(bytes.len()));
    if let Some(mime) = content_type {
        res.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    }
    res
}
fn not_found() -> Response {
    raw_json(404, r#"{"detail":"Not Found"}"#)
}
fn raw_json(status: u16, text: &'static str) -> Response {
    response(status, Some("application/json"), text)
}
fn json_response(status: u16, value: &Value) -> ResultResponse {
    Ok(response(
        status,
        Some("application/json"),
        serde_json::to_string(value).map_err(ApiError::internal)?,
    ))
}
fn html(text: &'static str) -> Response {
    response(200, Some("text/html; charset=utf-8"), text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pydantic_path_coercion() {
        assert_eq!(path_int(" +00_003.000 "), Ok("3".into()));
        assert_eq!(path_int("-0.0"), Ok("0".into()));
        assert_eq!(
            path_int("18446744073709551616"),
            Ok("18446744073709551616".into())
        );
        for bad in ["abc", "1.01", "1e2", "1__2", "１２", "- 1"] {
            assert_eq!(path_int(bad).unwrap_err().0, "int_parsing");
        }
        assert_eq!(
            path_int(&"9".repeat(4301)).unwrap_err().0,
            "int_parsing_size"
        );
    }

    #[test]
    fn route_and_method_matching() {
        let cart = Route::from_path("/cart/user").unwrap();
        assert!(cart.accepts(&Method::GET));
        assert!(cart.accepts(&Method::POST));
        assert!(!cart.accepts(&Method::HEAD));
        assert_eq!(cart.allow(), "POST");
        assert!(Route::from_path("/cart/user/").is_none());
        assert!(Route::from_path("/cart/a/b").is_none());
        assert!(Route::from_path("/docs").unwrap().accepts(&Method::HEAD));
    }
}
