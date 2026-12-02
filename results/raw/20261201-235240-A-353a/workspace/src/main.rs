mod cache;
mod db;
mod pyjson;

use std::{
    collections::VecDeque,
    env,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    http::{Method, StatusCode, header},
    response::Response,
};
use indexmap::IndexMap;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

#[derive(Clone)]
struct App(Arc<Service>);

struct Service {
    db: db::Database,
    cache: cache::Cache,
    receipts: String,
    metrics: Mutex<IndexMap<String, Stats>>,
    sync_workers: Semaphore,
    post_lock: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Stats {
    samples: VecDeque<f64>,
    count: u64,
    errors: u64,
}

impl Stats {
    fn add(&mut self, ms: f64, code: StatusCode) {
        if self.samples.len() == 500 {
            self.samples.pop_front();
        }
        self.samples.push_back(ms);
        self.count += 1;
        self.errors += u64::from(code.is_server_error());
    }

    fn value(&self) -> Value {
        let mut samples: Vec<_> = self.samples.iter().copied().collect();
        samples.sort_by(f64::total_cmp);
        let n = samples.len();
        let round = |n: f64| format!("{n:.1}").parse::<f64>().unwrap();
        json!({"count": self.count, "errors": self.errors,
            "p50_ms": round(samples[n / 2]),
            "p95_ms": round(samples[(n * 95 / 100).max(1) - 1])})
    }
}

pub enum ApiError {
    Busy,
    Cache,
    Internal,
}

impl ApiError {
    fn internal(error: impl std::fmt::Display) -> Self {
        log::error!("unhandled error: {error}");
        Self::Internal
    }

    fn response(&self) -> Response {
        let message = match self {
            Self::Busy => "database busy",
            Self::Cache => "cache error",
            Self::Internal => "internal error",
        };
        json_response(self.status(), json!({"error": message}))
    }

    fn status(&self) -> StatusCode {
        match self {
            Self::Busy => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

fn response(status: StatusCode, media: &'static str, body: impl Into<Body>) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, media)
        .body(body.into())
        .unwrap()
}

fn json_response(status: StatusCode, body: Value) -> Response {
    response(status, "application/json", body.to_string())
}

fn detail(status: StatusCode, message: &str) -> Response {
    json_response(status, json!({"detail": message}))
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
    OAuth,
    ReDoc,
}

fn route(path: &str) -> Option<Route<'_>> {
    match path
        .strip_prefix('/')?
        .split('/')
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["health"] => Some(Route::Health),
        ["metrics"] => Some(Route::Metrics),
        ["products"] => Some(Route::Products),
        ["products", pid] if !pid.is_empty() => Some(Route::Product(pid)),
        ["cart", user] if !user.is_empty() => Some(Route::Cart(user)),
        ["orders"] => Some(Route::Orders),
        ["orders", oid, "receipt"] if !oid.is_empty() => Some(Route::Receipt(oid)),
        ["openapi.json"] => Some(Route::OpenApi),
        ["docs"] => Some(Route::Docs),
        ["docs", "oauth2-redirect"] => Some(Route::OAuth),
        ["redoc"] => Some(Route::ReDoc),
        _ => None,
    }
}

impl Route<'_> {
    fn allows(self, method: &Method) -> bool {
        match self {
            Self::Orders => method == Method::POST,
            Self::Cart(_) => method == Method::GET || method == Method::POST,
            Self::OpenApi | Self::Docs | Self::OAuth | Self::ReDoc => {
                method == Method::GET || method == Method::HEAD
            }
            _ => method == Method::GET,
        }
    }

    fn allow(self) -> &'static str {
        match self {
            // Starlette uses the first matching route, even for cart's two registrations.
            Self::Orders | Self::Cart(_) => "POST",
            Self::OpenApi | Self::Docs | Self::OAuth | Self::ReDoc => "GET, HEAD",
            _ => "GET",
        }
    }
}

async fn handle(State(App(app)): State<App>, request: Request) -> Response {
    let started = Instant::now();
    let path = percent_encoding::percent_decode_str(request.uri().path()).decode_utf8_lossy();
    let path = path.into_owned();
    let bucket = path
        .split('/')
        .nth(1)
        .filter(|s| !s.is_empty())
        .unwrap_or("root");
    let method = request.method().clone();
    let result = dispatch(&app, request, &path).await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    match &result {
        Err(ApiError::Internal) => {
            app.metrics
                .lock()
                .unwrap()
                .entry(bucket.into())
                .or_default()
                .errors += 1
        }
        _ => {
            let status = result
                .as_ref()
                .map_or_else(|err| err.status(), Response::status);
            {
                let mut metrics = app.metrics.lock().unwrap();
                let stats = metrics.entry(bucket.into()).or_default();
                let first_sample = stats.samples.is_empty();
                stats.add(ms, status);
                // Only responses add a latency bucket. An earlier unhandled error
                // still contributes to errors, but does not set its position.
                if first_sample && let Some(index) = metrics.get_index_of(bucket) {
                    let last = metrics.len() - 1;
                    metrics.move_index(index, last);
                }
            }
            log::info!("{method} {path} {} {ms:.0}ms", status.as_u16());
        }
    }
    let mut response = result.unwrap_or_else(|err| err.response());
    response
        .headers_mut()
        .insert(header::SERVER, header::HeaderValue::from_static("uvicorn"));
    if method == Method::HEAD {
        // Uvicorn drops the body without dropping the original Content-Length.
        use axum::body::HttpBody;
        if let Some(len) = response.body().size_hint().exact() {
            response
                .headers_mut()
                .insert(header::CONTENT_LENGTH, header::HeaderValue::from(len));
        }
        *response.body_mut() = Body::empty();
    }
    response
}

async fn dispatch(app: &Service, request: Request, path: &str) -> Result<Response, ApiError> {
    let Some(route) = route(path) else {
        let trimmed = path.trim_end_matches('/');
        let alt = if trimmed != path {
            trimmed.to_owned()
        } else {
            format!("{path}/")
        };
        if path != "/" && self::route(&alt).is_some() {
            return redirect(&request, &alt);
        }
        return Ok(detail(StatusCode::NOT_FOUND, "Not Found"));
    };
    if !route.allows(request.method()) {
        let mut response = detail(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
        response.headers_mut().insert(
            header::ALLOW,
            header::HeaderValue::from_static(route.allow()),
        );
        return Ok(response);
    }
    let write = request.method() == Method::POST;
    let pid = if let Route::Product(pid) = route {
        match parse_pid(pid) {
            Ok(pid) => Some(pid),
            Err((kind, msg)) => {
                return Ok(json_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    json!({"detail": [{"type": kind, "loc": ["path", "pid"], "msg": msg, "input": pid}]}),
                ));
            }
        }
    } else {
        None
    };
    let _worker = if !write
        && !matches!(
            route,
            Route::OpenApi | Route::Docs | Route::OAuth | Route::ReDoc
        ) {
        Some(app.sync_workers.acquire().await.unwrap())
    } else {
        None
    };
    let ok = |data| json_response(StatusCode::OK, data);
    Ok(match route {
        Route::Health => ok(json!({"status": "ok"})),
        Route::Metrics => {
            let mut counts: serde_json::Map<String, Value> = app
                .metrics
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, stats)| !stats.samples.is_empty())
                .map(|(key, stats)| (key.clone(), stats.value()))
                .collect();
            counts.insert("queue".into(), app.cache.metrics().await);
            ok(Value::Object(counts))
        }
        Route::Products => {
            let category =
                form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
                    .filter(|(key, _)| key == "category")
                    .map(|(_, value)| value)
                    .last();
            ok(app
                .db
                .products(category.as_deref().unwrap_or("cat-1"))
                .await?)
        }
        Route::Product(_) => match app.db.product(pid.as_deref().unwrap()).await? {
            Some(value) => ok(value),
            None => detail(StatusCode::NOT_FOUND, "Not Found"),
        },
        Route::Cart(user) if write => {
            let body = read_json(request).await?;
            let _guard = app.post_lock.lock().await;
            app.cache.add(user, body).await?;
            ok(json!({"ok": true}))
        }
        Route::Cart(user) => response(
            StatusCode::OK,
            "application/json",
            app.cache.cart(user).await?,
        ),
        Route::Orders => {
            let body = read_json(request).await?;
            let _guard = app.post_lock.lock().await;
            json_response(StatusCode::ACCEPTED, app.cache.enqueue(body).await?)
        }
        Route::Receipt(oid) => {
            let path = std::path::Path::new(&app.receipts).join(format!("{oid}.txt"));
            let receipt = tokio::task::spawn_blocking(move || {
                if !path.exists() {
                    return Ok(None);
                }
                std::fs::read_to_string(path)
                    .map(|s| Some(s.replace("\r\n", "\n").replace('\r', "\n")))
            })
            .await
            .map_err(ApiError::internal)?
            .map_err(ApiError::internal)?;
            match receipt {
                Some(text) => response(StatusCode::OK, "text/plain; charset=utf-8", text),
                None => detail(StatusCode::NOT_FOUND, "receipt not ready"),
            }
        }
        Route::OpenApi => response(
            StatusCode::OK,
            "application/json",
            include_str!("assets/openapi.json"),
        ),
        Route::Docs => response(
            StatusCode::OK,
            "text/html; charset=utf-8",
            include_str!("assets/docs.html"),
        ),
        Route::OAuth => response(
            StatusCode::OK,
            "text/html; charset=utf-8",
            include_str!("assets/oauth.html"),
        ),
        Route::ReDoc => response(
            StatusCode::OK,
            "text/html; charset=utf-8",
            include_str!("assets/redoc.html"),
        ),
    })
}

async fn read_json(request: Request) -> Result<pyjson::Value, ApiError> {
    let bytes = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(ApiError::internal)?;
    pyjson::loads(&bytes).map_err(ApiError::internal)
}

fn parse_pid(value: &str) -> Result<String, (&'static str, &'static str)> {
    const BAD: (&str, &str) = (
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    );
    let digits = value.trim();
    let (neg, digits) = if let Some(s) = digits.strip_prefix('-') {
        (true, s)
    } else {
        (false, digits.strip_prefix('+').unwrap_or(digits))
    };
    let digits = if let Some((whole, fraction)) = digits.split_once('.') {
        if fraction.is_empty() || fraction.bytes().any(|b| b != b'0') {
            return Err(BAD);
        }
        whole
    } else {
        digits
    };
    let mut integer = String::new();
    for (i, b) in digits.bytes().enumerate() {
        match b {
            b'0'..=b'9' => integer.push(b as char),
            b'_' if digits
                .as_bytes()
                .get(i.wrapping_sub(1))
                .is_some_and(u8::is_ascii_digit)
                && digits.as_bytes().get(i + 1).is_some_and(u8::is_ascii_digit) =>
            {
                ()
            }
            _ => return Err(BAD),
        }
    }
    if integer.is_empty() {
        return Err(BAD);
    }
    let integer = integer.trim_start_matches('0');
    if integer.len() > 4300 {
        return Err((
            "int_parsing_size",
            "Unable to parse input string as an integer, exceeded maximum size",
        ));
    }
    Ok(if integer.is_empty() {
        "0".into()
    } else if neg {
        format!("-{integer}")
    } else {
        integer.into()
    })
}

fn redirect(request: &Request, path: &str) -> Result<Response, ApiError> {
    let local = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|info| info.0.ip().to_string() == "127.0.0.1");
    let forwarded = if local {
        request
            .headers()
            .get("x-forwarded-proto")
            .and_then(|value| value.to_str().ok())
    } else {
        None
    };
    let scheme = if matches!(forwarded, Some("https" | "wss")) {
        "https"
    } else {
        "http"
    };
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("localhost:8000");
    let uri = request.uri();
    let query = uri
        .query()
        .filter(|query| !query.is_empty())
        .map_or_else(String::new, |query| format!("?{query}"));
    let url = format!("{scheme}://{host}{path}{query}");
    // Starlette's RedirectResponse uses urllib.quote with these additional safe bytes.
    let mut location = String::new();
    use std::fmt::Write;
    for b in url.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~:/%#?=@[]!$&'()*+,;".contains(&b) {
            location.push(b as char);
        } else {
            write!(location, "%{b:02X}").unwrap();
        }
    }
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, location)
        .body(Body::empty())
        .map_err(ApiError::internal)
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_owned())
}

struct Logger;
impl log::Log for Logger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f");
        let level = if record.level() == log::Level::Warn {
            "WARNING"
        } else {
            record.level().as_str()
        };
        eprintln!("{now} {level} api {}", record.args());
    }
    fn flush(&self) {}
}

#[tokio::main]
async fn main() {
    let level = match env_or("LOG_LEVEL", "INFO").as_str() {
        "CRITICAL" | "FATAL" => log::LevelFilter::Off,
        "ERROR" => log::LevelFilter::Error,
        "WARN" | "WARNING" => log::LevelFilter::Warn,
        "INFO" => log::LevelFilter::Info,
        "DEBUG" => log::LevelFilter::Debug,
        "NOTSET" => log::LevelFilter::Trace,
        _ => panic!("unknown LOG_LEVEL"),
    };
    log::set_logger(&Logger).unwrap();
    log::set_max_level(level);
    let db = db::Database::new();
    let cache = cache::Cache::new(env::var("REDIS_URL").expect("REDIS_URL"));
    log::info!("api started pool_max={} db_host={}", db.max, db.host);
    let app = App(Arc::new(Service {
        db,
        cache,
        receipts: env_or("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::default(),
        sync_workers: Semaphore::new(40),
        post_lock: tokio::sync::Mutex::new(()),
    }));
    let app = Router::new().fallback(handle).with_state(app);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown())
    .await
    .unwrap();
}

async fn shutdown() {
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_matches_integer_path_coercion() {
        for (input, expected) in [
            ("  +00_12.00 ", "12"),
            ("-0", "0"),
            ("-1", "-1"),
            ("9223372036854775808", "9223372036854775808"),
        ] {
            assert_eq!(parse_pid(input).unwrap(), expected);
        }
        for input in ["", "1e2", "1.01", "1__2", "１２", "--1"] {
            assert_eq!(parse_pid(input).unwrap_err().0, "int_parsing");
        }
    }

    #[test]
    fn metrics_keep_the_latest_five_hundred_and_count_all_responses() {
        let mut stats = Stats::default();
        for i in 0..1000 {
            let status = if i == 1 {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            };
            stats.add(f64::from(i), status);
        }
        assert_eq!(
            stats.value(),
            json!({"count": 1000, "errors": 1, "p50_ms": 750.0, "p95_ms": 974.0})
        );
    }
}
