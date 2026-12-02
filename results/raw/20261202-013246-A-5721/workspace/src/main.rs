mod cache;
mod db;
mod json_compat;

use std::{
    collections::VecDeque,
    fmt::Display,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    http::{Method, StatusCode, header},
    response::Response,
};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;

use crate::{cache::Cache, db::Db};

#[derive(Debug)]
enum ApiError {
    Busy,
    Cache(String),
    Internal(String),
}
impl ApiError {
    fn internal(error: impl Display) -> Self {
        Self::Internal(error.to_string())
    }
}

struct App {
    db: Db,
    cache: Cache,
    receipts: PathBuf,
    samples: Mutex<Vec<(String, Stats)>>,
    // Starlette runs synchronous routes in a shared thread pool (40 tokens by default).
    sync_routes: Semaphore,
}

#[derive(Default)]
struct Stats {
    times: VecDeque<f64>,
    count: u64,
    errors: u64,
}

impl App {
    fn record(&self, group: &str, status: Option<StatusCode>, ms: f64) {
        let mut stats = self.samples.lock().unwrap();
        let idx = stats
            .iter()
            .position(|(key, _)| key == group)
            .unwrap_or_else(|| {
                stats.push((group.to_owned(), Stats::default()));
                stats.len() - 1
            });
        let s = &mut stats[idx].1;
        match status {
            Some(status) => {
                if s.times.len() == 500 {
                    s.times.pop_front();
                }
                s.times.push_back(ms);
                s.count += 1;
                if status.is_server_error() {
                    s.errors += 1;
                }
            }
            None => s.errors += 1, // The global exception handler runs outside the metrics middleware.
        }
    }

    async fn metrics(&self) -> Value {
        let mut snapshot = Map::new();
        {
            let all = self.samples.lock().unwrap();
            for (group, s) in all.iter().filter(|(_, s)| !s.times.is_empty()) {
                let mut sorted: Vec<_> = s.times.iter().copied().collect();
                sorted.sort_by(f64::total_cmp);
                let n = sorted.len();
                let p95 = (n * 95 / 100).checked_sub(1).unwrap_or(n - 1);
                let round = |x| format!("{x:.1}").parse::<f64>().unwrap();
                snapshot.insert(
                    group.clone(),
                    json!({
                        "count": s.count, "errors": s.errors,
                        "p50_ms": round(sorted[n / 2]), "p95_ms": round(sorted[p95]),
                    }),
                );
            }
        }
        let queue = async {
            Ok::<_, String>(json!({
                "orders_pending": self.cache.llen("orders").await?,
                "orders_processing": self.cache.llen("orders:processing").await?,
                "orders_failed": self.cache.llen("orders:failed").await?,
            }))
        }
        .await;
        snapshot.insert(
            "queue".into(),
            queue.unwrap_or_else(|error| json!({"error": error})),
        );
        Value::Object(snapshot)
    }
}

#[derive(Clone, Copy)]
enum Route<'p> {
    Health,
    Metrics,
    Products,
    Product(&'p str),
    Cart(&'p str),
    Orders,
    Receipt(&'p str),
    Docs(&'static str, &'static str),
}

fn route(path: &str) -> Option<Route<'_>> {
    use Route::*;
    const HTML: &str = "text/html; charset=utf-8";
    match path {
        "/health" => Some(Health),
        "/metrics" => Some(Metrics),
        "/products" => Some(Products),
        "/orders" => Some(Orders),
        "/docs" => Some(Docs(HTML, include_str!("docs/swagger.html"))),
        "/docs/oauth2-redirect" => Some(Docs(HTML, include_str!("docs/oauth.html"))),
        "/redoc" => Some(Docs(HTML, include_str!("docs/redoc.html"))),
        "/openapi.json" => Some(Docs("application/json", include_str!("docs/openapi.json"))),
        _ => {
            let parts: Vec<_> = path.split('/').collect();
            match parts.as_slice() {
                ["", "products", pid] if !pid.is_empty() => Some(Product(pid)),
                ["", "cart", user] if !user.is_empty() => Some(Cart(user)),
                ["", "orders", oid, "receipt"] if !oid.is_empty() => Some(Receipt(oid)),
                _ => None,
            }
        }
    }
}

async fn entry(State(app): State<Arc<App>>, request: Request) -> Response {
    let start = Instant::now();
    let path = percent_encoding::percent_decode_str(request.uri().path())
        .decode_utf8_lossy()
        .into_owned();
    let method = request.method().clone();
    let group = path
        .split('/')
        .nth(1)
        .filter(|s| !s.is_empty())
        .unwrap_or("root");
    let (mut response, count) = match dispatch(&app, &path, request).await {
        Ok(response) => (response, true),
        Err(ApiError::Busy) => (
            json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"database busy"}),
            ),
            true,
        ),
        Err(ApiError::Cache(error)) => {
            log(40, &format!("redis error: {error}"));
            (
                json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error":"cache error"}),
                ),
                true,
            )
        }
        Err(ApiError::Internal(error)) => {
            log(40, &format!("unhandled error: {error}"));
            (
                json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"error":"internal error"}),
                ),
                false,
            )
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    app.record(group, count.then_some(response.status()), ms);
    if count {
        log(
            20,
            &format!("{method} {path} {} {ms:.0}ms", response.status().as_u16()),
        );
    }
    // Uvicorn preserves the entity headers but sends no body on HEAD (including a 405).
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
        .headers_mut()
        .insert(header::SERVER, header::HeaderValue::from_static("uvicorn"));
    response
}

async fn dispatch(app: &App, path: &str, req: Request) -> Result<Response, ApiError> {
    use Route::*;
    let Some(route) = route(path) else {
        if path != "/" {
            let alternate = if path.ends_with('/') {
                path.trim_end_matches('/').to_owned()
            } else {
                format!("{path}/")
            };
            if route(&alternate).is_some() {
                return Ok(redirect(&req, &alternate));
            }
        }
        return Ok(detail(StatusCode::NOT_FOUND, "Not Found"));
    };
    let method = req.method();
    // For the two cart handlers Starlette returns the first partial match's Allow header.
    let allow = match route {
        Cart(..) | Orders => "POST",
        Docs(..) => "GET, HEAD",
        _ => "GET",
    };
    let allowed = match route {
        Cart(..) => *method == Method::POST || *method == Method::GET,
        Orders => *method == Method::POST,
        Docs(..) => *method == Method::GET || *method == Method::HEAD,
        _ => *method == Method::GET,
    };
    if !allowed {
        let mut res = detail(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
        res.headers_mut()
            .insert(header::ALLOW, header::HeaderValue::from_static(allow));
        return Ok(res);
    }

    let pid = if let Product(pid) = route {
        match parse_pid(pid) {
            Ok(pid) => Some(pid),
            Err((kind, msg)) => {
                return Ok(json_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    json!({"detail":[{"type":kind,"loc":["path","pid"],"msg":msg,"input":pid}]}),
                ));
            }
        }
    } else {
        None
    };
    let _sync_slot = if *method == Method::GET && !matches!(route, Docs(..)) {
        Some(app.sync_routes.acquire().await.unwrap())
    } else {
        None
    };
    let data = match route {
        Health => json!({"status":"ok"}),
        Metrics => app.metrics().await,
        Products => {
            let category = url::form_urlencoded::parse(req.uri().query().unwrap_or("").as_bytes())
                .filter(|(k, _)| k == "category")
                .last()
                .map(|(_, v)| v);
            app.db
                .products(category.as_deref().unwrap_or("cat-1"))
                .await?
        }
        Product(_) => match app.db.product(pid.as_deref().unwrap()).await? {
            Some(item) => item,
            None => return Ok(detail(StatusCode::NOT_FOUND, "Not Found")),
        },
        Cart(user) if *method == Method::POST => {
            let data = read_json(req).await?;
            let product_id = field(&data, "product_id")?;
            let key = format!("cart:{user}");
            app.cache
                .command::<i64>(
                    redis::cmd("HSET")
                        .arg(&key)
                        .arg(json_compat::python_str(product_id))
                        .arg(json_compat::python_dump(&data)),
                )
                .await?;
            app.cache
                .command::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600))
                .await?;
            json!({"ok":true})
        }
        Cart(user) => {
            let cart: Vec<(String, String)> = app
                .cache
                .command(redis::cmd("HGETALL").arg(format!("cart:{user}")))
                .await?;
            Value::Object(
                cart.into_iter()
                    .map(|(k, v)| {
                        json_compat::parse(v.as_bytes())
                            .and_then(|v| json_compat::normalize(v).map(|v| (k, v)))
                    })
                    .collect::<Result<_, ApiError>>()?,
            )
        }
        Orders => {
            let data = read_json(req).await?;
            let id = uuid::Uuid::new_v4().to_string();
            let order =
                json!({"id":id,"user_id":field(&data, "user_id")?,"items":field(&data, "items")?});
            app.cache
                .command::<i64>(
                    redis::cmd("LPUSH")
                        .arg("orders")
                        .arg(json_compat::python_dump(&order)),
                )
                .await?;
            return Ok(json_response(
                StatusCode::ACCEPTED,
                json!({"id":id,"status":"queued"}),
            ));
        }
        Receipt(oid) => {
            let file = app.receipts.join(format!("{oid}.txt"));
            if !tokio::fs::try_exists(&file).await.unwrap_or(false) {
                return Ok(detail(StatusCode::NOT_FOUND, "receipt not ready"));
            }
            let content = tokio::fs::read_to_string(file)
                .await
                .map_err(ApiError::internal)?;
            return Ok(entity(
                StatusCode::OK,
                "text/plain; charset=utf-8",
                content.replace("\r\n", "\n").replace('\r', "\n"),
            ));
        }
        Docs(mime, body) => return Ok(entity(StatusCode::OK, mime, body)),
    };
    Ok(json_response(StatusCode::OK, data))
}

async fn read_json(req: Request) -> Result<Value, ApiError> {
    let body = to_bytes(req.into_body(), usize::MAX)
        .await
        .map_err(ApiError::internal)?;
    json_compat::parse(&body)
}

fn field<'a>(body: &'a Value, name: &str) -> Result<&'a Value, ApiError> {
    body.get(name)
        .ok_or_else(|| ApiError::internal(format!("missing or inaccessible JSON field '{name}'")))
}

fn entity(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Body> + AsRef<[u8]>,
) -> Response {
    let len = body.as_ref().len();
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, len)
        .body(body.into())
        .unwrap()
}

fn json_response(status: StatusCode, body: Value) -> Response {
    entity(status, "application/json", body.to_string())
}

fn detail(status: StatusCode, detail: &str) -> Response {
    json_response(status, json!({"detail":detail}))
}

fn redirect(req: &Request, path: &str) -> Response {
    let trusted = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|addr| addr.0.ip().is_loopback());
    let scheme = if trusted
        && req
            .headers()
            .get("x-forwarded-proto")
            .is_some_and(|v| v.as_bytes() == b"https")
    {
        "https"
    } else {
        "http"
    };
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()))
        .unwrap_or("localhost:8000");
    let query = req
        .uri()
        .query()
        .filter(|q| !q.is_empty())
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let url = format!("{scheme}://{host}{path}{query}");
    let mut escaped = String::new();
    for c in url.bytes() {
        if c.is_ascii_alphanumeric() || b"-._~:/%#?=@[]!$&'()*+,;".contains(&c) {
            escaped.push(c as char);
        } else {
            use std::fmt::Write;
            write!(escaped, "%{c:02X}").unwrap();
        }
    }
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, escaped)
        .header(header::CONTENT_LENGTH, 0)
        .body(Body::empty())
        .unwrap()
}

fn parse_pid(input: &str) -> Result<String, (&'static str, &'static str)> {
    let invalid = (
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    );
    let limit = (
        "int_parsing_size",
        "Unable to parse input string as an integer, exceeded maximum size",
    );
    let input = input.trim();
    let negative = input.starts_with('-');
    let number = input.strip_prefix(['+', '-']).unwrap_or(input);
    let (whole, fractional) = number.split_once('.').unwrap_or((number, "0"));
    if fractional.is_empty()
        || !fractional.bytes().all(|b| b == b'0')
        || whole.is_empty()
        || whole
            .split('_')
            .any(|part| part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(invalid);
    }
    let digits = whole.replace('_', "");
    let digits = digits.trim_start_matches('0');
    if digits.len() > 4300 {
        return Err(limit);
    }
    Ok(if digits.is_empty() {
        "0".into()
    } else if negative {
        format!("-{digits}")
    } else {
        digits.into()
    })
}

fn env_default(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.into())
}

fn log(level: u8, message: &str) {
    static FILTER: OnceLock<u8> = OnceLock::new();
    if level >= *FILTER.get_or_init(|| log_level(&env_default("LOG_LEVEL", "INFO")).unwrap_or(20)) {
        let name = match level {
            20 => "INFO",
            30 => "WARNING",
            _ => "ERROR",
        };
        eprintln!(
            "{} {name} api {message}",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f")
        );
    }
}

fn log_level(level: &str) -> Option<u8> {
    Some(match level {
        "NOTSET" => 0,
        "DEBUG" => 10,
        "INFO" => 20,
        "WARN" | "WARNING" => 30,
        "ERROR" => 40,
        "FATAL" | "CRITICAL" => 50,
        _ => return None,
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Python accepts JSON documents nested close to 1,000 containers deep.
    // Give the JSON visitor room for that depth even in an unoptimized build.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(8 * 1024 * 1024)
        .build()?
        .block_on(serve())
}

async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    if log_level(&env_default("LOG_LEVEL", "INFO")).is_none() {
        return Err("invalid LOG_LEVEL".into());
    }
    let app = Arc::new(App {
        cache: Cache::new(&std::env::var("REDIS_URL")?)?,
        db: Db::from_env()?,
        receipts: env_default("RECEIPTS_DIR", "/data/receipts").into(),
        samples: Mutex::default(),
        sync_routes: Semaphore::new(40),
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await?;
    let router = Router::new().fallback(entry).with_state(app);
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
