mod cache;
mod db;
mod metrics;
mod py_json;

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    response::Response,
};
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use std::{env, error::Error, path::PathBuf, sync::Arc, time::Instant};
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;

struct App {
    db: db::Db,
    cache: cache::Cache,
    receipts: PathBuf,
    metrics: metrics::Metrics,
    writes: Mutex<()>,
    sync_handlers: Semaphore,
    log_level: u8,
    pool_max: String,
    pool_timeout: f64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let log_level = match env::var("LOG_LEVEL").as_deref().unwrap_or("INFO") {
        "NOTSET" => 0,
        "DEBUG" => 10,
        "INFO" => 20,
        "WARN" | "WARNING" => 30,
        "ERROR" => 40,
        "FATAL" | "CRITICAL" => 50,
        _ => return Err("unknown LOG_LEVEL".into()),
    };
    let state = Arc::new(App {
        db: db::create_pool()?,
        cache: cache::Cache::new(&env::var("REDIS_URL")?)?,
        receipts: env::var_os("RECEIPTS_DIR")
            .unwrap_or_else(|| "/data/receipts".into())
            .into(),
        metrics: metrics::Metrics::default(),
        writes: Mutex::new(()),
        // Default AnyIO worker capacity shared by FastAPI sync handlers.
        sync_handlers: Semaphore::new(40),
        log_level,
        pool_max: env::var("DB_POOL_MAX").unwrap_or_else(|_| "10".into()),
        pool_timeout: env::var("DB_POOL_TIMEOUT")
            .unwrap_or_else(|_| "3".into())
            .trim()
            .parse()?,
    });
    if log_level <= 20 {
        eprintln!(
            "INFO api api started pool_max={} db_host={}",
            state.pool_max,
            env::var("DB_HOST")?
        );
    }
    let router = Router::new().fallback(handle).with_state(state);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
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
    Framework(&'static str, &'static str),
}

fn route(path: &str) -> Option<Route<'_>> {
    // The reference regexes use `$`, which also matches before one final LF.
    exact_route(path).or_else(|| exact_route(path.strip_suffix('\n')?))
}

fn exact_route(path: &str) -> Option<Route<'_>> {
    use Route::*;
    let mut parts = path.strip_prefix('/')?.split('/');
    match (parts.next()?, parts.next(), parts.next(), parts.next()) {
        ("health", None, None, None) => Some(Health),
        ("metrics", None, None, None) => Some(Metrics),
        ("products", None, None, None) => Some(Products),
        ("products", Some(pid), None, None) if !pid.is_empty() => Some(Product(pid)),
        ("cart", Some(user), None, None) if !user.is_empty() => Some(Cart(user)),
        ("orders", None, None, None) => Some(Order),
        ("orders", Some(oid), Some("receipt"), None) if !oid.is_empty() => Some(Receipt(oid)),
        ("openapi.json", None, None, None) => Some(Framework(
            "application/json",
            include_str!("framework/openapi.json"),
        )),
        ("docs", None, None, None) => Some(Framework(
            "text/html; charset=utf-8",
            include_str!("framework/docs.html"),
        )),
        ("docs", Some("oauth2-redirect"), None, None) => Some(Framework(
            "text/html; charset=utf-8",
            include_str!("framework/oauth.html"),
        )),
        ("redoc", None, None, None) => Some(Framework(
            "text/html; charset=utf-8",
            include_str!("framework/redoc.html"),
        )),
        _ => None,
    }
}

impl Route<'_> {
    fn permits(self, method: &Method) -> bool {
        match self {
            Self::Order => method == Method::POST,
            Self::Cart(_) => method == Method::POST || method == Method::GET,
            Self::Framework(..) => method == Method::HEAD || method == Method::GET,
            _ => method == Method::GET,
        }
    }
    fn allow(self) -> &'static str {
        match self {
            Self::Cart(_) | Self::Order => "POST",
            Self::Framework(..) => "HEAD, GET",
            _ => "GET",
        }
    }
}

fn response(status: StatusCode, content_type: &'static str, body: impl Into<Body>) -> Response {
    let mut result = Response::new(body.into());
    *result.status_mut() = status;
    result
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    result
}

fn json_response(status: StatusCode, body: Value) -> Response {
    response(status, "application/json", body.to_string())
}

fn ok(body: Value) -> Response {
    json_response(StatusCode::OK, body)
}
fn detail(status: StatusCode, message: &str) -> Response {
    json_response(status, json!({"detail":message}))
}

#[derive(Debug)]
enum Failure {
    PoolTimeout,
    Cache(redis::RedisError),
    Internal(String),
}

impl Failure {
    fn internal(error: impl std::fmt::Display) -> Self {
        Self::Internal(error.to_string())
    }
    fn from_pool(error: bb8::RunError<tokio_postgres::Error>) -> Self {
        match error {
            bb8::RunError::TimedOut => Self::PoolTimeout,
            e => Self::internal(e),
        }
    }
    fn into_response(self) -> (Response, bool) {
        let (status, error, handled) = match &self {
            Self::PoolTimeout => (StatusCode::SERVICE_UNAVAILABLE, "database busy", true),
            Self::Cache(error) if cache::is_response_error(error) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "cache error", true)
            }
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal error", false),
        };
        (json_response(status, json!({"error":error})), handled)
    }
}

async fn handle(State(app): State<Arc<App>>, request: Request) -> Response {
    let start = Instant::now();
    let path = percent_decode_str(request.uri().path())
        .decode_utf8_lossy()
        .into_owned();
    let group = path
        .split('/')
        .nth(1)
        .filter(|s| !s.is_empty())
        .unwrap_or("root");
    let method = request.method().clone();
    let (mut response, handled) = match dispatch(&app, &path, request).await {
        Ok(response) => (response, true),
        Err(error) => {
            if app.log_level <= 40 {
                match &error {
                    Failure::PoolTimeout => eprintln!(
                        "ERROR api PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                        app.pool_timeout, app.pool_max
                    ),
                    Failure::Cache(error) if cache::is_response_error(error) => {
                        eprintln!("ERROR api redis error: {error}")
                    }
                    Failure::Cache(error) => eprintln!("ERROR api unhandled error: {error}"),
                    Failure::Internal(error) => eprintln!("ERROR api unhandled error: {error}"),
                }
            }
            error.into_response()
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    app.metrics
        .record(group, handled, response.status().is_server_error(), ms);
    if handled && app.log_level <= 20 {
        eprintln!(
            "INFO api {method} {path} {} {:.0}ms",
            response.status().as_u16(),
            ms
        );
    }
    if !handled {
        // The generic exception re-raises after sending the response in Uvicorn.
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
        .headers_mut()
        .insert(header::SERVER, HeaderValue::from_static("uvicorn"));
    response
}

async fn dispatch(app: &App, path: &str, request: Request) -> Result<Response, Failure> {
    let Some(route) = route(path) else {
        return Ok(unmatched(path, &request));
    };
    if !route.permits(request.method()) {
        let mut result = detail(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
        result
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static(route.allow()));
        return Ok(result);
    }
    match route {
        Route::Health => {
            let _slot = app
                .sync_handlers
                .acquire()
                .await
                .map_err(Failure::internal)?;
            Ok(ok(json!({"status":"ok"})))
        }
        Route::Framework(content_type, body) => Ok(response(StatusCode::OK, content_type, body)),
        Route::Metrics => {
            let _slot = app
                .sync_handlers
                .acquire()
                .await
                .map_err(Failure::internal)?;
            let mut snapshot = app.metrics.snapshot();
            snapshot.insert("queue".into(), app.cache.queue().await);
            Ok(ok(Value::Object(snapshot)))
        }
        Route::Products => {
            let category =
                url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
                    .filter_map(|(key, value)| (key == "category").then_some(value))
                    .last();
            let _slot = app
                .sync_handlers
                .acquire()
                .await
                .map_err(Failure::internal)?;
            let mut connection = app.db.get().await.map_err(Failure::from_pool)?;
            let result =
                db::products(&mut connection, category.as_deref().unwrap_or("cat-1")).await;
            Ok(ok(result.map_err(Failure::internal)?))
        }
        Route::Product(raw) => {
            let pid = match db::parse_pid(raw) {
                Ok(pid) => pid,
                Err((kind, message)) => {
                    return Ok(json_response(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        json!({"detail":[{"type":kind,"loc":["path","pid"],"msg":message,"input":raw}]}),
                    ));
                }
            };
            let _slot = app
                .sync_handlers
                .acquire()
                .await
                .map_err(Failure::internal)?;
            let mut connection = app.db.get().await.map_err(Failure::from_pool)?;
            let product = db::product(&mut connection, &pid)
                .await
                .map_err(Failure::internal)?;
            Ok(product.map_or_else(|| detail(StatusCode::NOT_FOUND, "Not Found"), ok))
        }
        Route::Cart(user) => {
            let key = format!("cart:{user}");
            if request.method() == Method::POST {
                let body = body_json(request).await?;
                let product = py_json::str_value(required(&body, "product_id")?)
                    .map_err(Failure::internal)?;
                let value = py_json::dumps(&body).map_err(Failure::internal)?;
                let _write = app.writes.lock().await;
                app.cache
                    .put_cart(&key, &product, &value)
                    .await
                    .map_err(Failure::Cache)?;
                Ok(ok(json!({"ok":true})))
            } else {
                let _slot = app
                    .sync_handlers
                    .acquire()
                    .await
                    .map_err(Failure::internal)?;
                let entries = app.cache.cart(&key).await.map_err(Failure::Cache)?;
                let mut result = indexmap::IndexMap::new();
                for (k, v) in entries {
                    let k = std::str::from_utf8(&k).map_err(Failure::internal)?;
                    let v = std::str::from_utf8(&v).map_err(Failure::internal)?;
                    // json.loads(str), unlike json.loads(bytes), rejects a UTF-8 BOM.
                    if v.starts_with('\u{feff}') {
                        return Err(Failure::internal("unexpected BOM"));
                    }
                    result.insert(
                        k.encode_utf16().collect(),
                        py_json::loads(v.as_bytes()).map_err(Failure::internal)?,
                    );
                }
                let body = py_json::http_json(&py_json::Value::Object(result))
                    .map_err(Failure::internal)?;
                Ok(response(StatusCode::OK, "application/json", body))
            }
        }
        Route::Order => {
            let body = body_json(request).await?;
            let id = Uuid::new_v4().to_string();
            let order = py_json::order(&id, required(&body, "user_id")?, required(&body, "items")?)
                .map_err(Failure::internal)?;
            let _write = app.writes.lock().await;
            app.cache.enqueue(&order).await.map_err(Failure::Cache)?;
            Ok(json_response(
                StatusCode::ACCEPTED,
                json!({"id":id,"status":"queued"}),
            ))
        }
        Route::Receipt(oid) => {
            let _slot = app
                .sync_handlers
                .acquire()
                .await
                .map_err(Failure::internal)?;
            let file = app.receipts.join(format!("{oid}.txt"));
            if tokio::fs::metadata(&file).await.is_err() {
                return Ok(detail(StatusCode::NOT_FOUND, "receipt not ready"));
            }
            let text = tokio::fs::read_to_string(file)
                .await
                .map_err(Failure::internal)?;
            Ok(response(
                StatusCode::OK,
                "text/plain; charset=utf-8",
                text.replace("\r\n", "\n").replace('\r', "\n"),
            ))
        }
    }
}

fn required<'a>(value: &'a py_json::Value, key: &str) -> Result<&'a py_json::Value, Failure> {
    value
        .get(key)
        .ok_or_else(|| Failure::internal(format!("missing key {key}")))
}

async fn body_json(request: Request) -> Result<py_json::Value, Failure> {
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(Failure::internal)?;
    py_json::loads(&body).map_err(Failure::internal)
}

fn unmatched(path: &str, request: &Request) -> Response {
    if path != "/" {
        let alternate = if path.ends_with('/') {
            path.trim_end_matches('/').to_owned()
        } else {
            format!("{path}/")
        };
        if route(&alternate).is_some() {
            let host = request
                .headers()
                .get(header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("127.0.0.1:8000");
            let raw_query = request
                .uri()
                .query()
                .filter(|q| !q.is_empty())
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let url = format!("http://{host}{alternate}{raw_query}");
            let location: String = url
                .bytes()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || b":/?#[]@!$&'()*+,;=%-._~".contains(&c) {
                        (c as char).to_string()
                    } else {
                        format!("%{c:02X}")
                    }
                })
                .collect();
            if let Ok(location) = HeaderValue::from_str(&location) {
                let mut result = Response::new(Body::empty());
                *result.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                result.headers_mut().insert(header::LOCATION, location);
                return result;
            }
        }
    }
    detail(StatusCode::NOT_FOUND, "Not Found")
}
