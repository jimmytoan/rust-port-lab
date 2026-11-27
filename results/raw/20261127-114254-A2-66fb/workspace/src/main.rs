use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

struct Pool {
    dsn: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

enum PgErr {
    Busy,
    Other,
}

async fn connect(cfg: &tokio_postgres::Config) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (c, conn) = cfg.connect(tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}

impl Pool {
    async fn get(&self) -> Result<(tokio::sync::OwnedSemaphorePermit, tokio_postgres::Client), PgErr> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(PgErr::Busy),
        };
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok((permit, c));
        }
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(PgErr::Busy);
            }
            if let Ok(Ok(c)) = tokio::time::timeout(left, connect(&self.dsn)).await {
                return Ok((permit, c));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(left.min(Duration::from_millis(100))).await;
        }
    }
    fn put(&self, c: tokio_postgres::Client) {
        self.idle.lock().unwrap().push(c);
    }
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, i64>,
    errors: HashMap<String, i64>,
}

struct App {
    pool: Pool,
    redis: redis::Client,
    receipts: String,
    metrics: Mutex<Metrics>,
}

// handler outcome
enum Out {
    R(StatusCode, &'static str, String, Option<(&'static str, String)>),
    Unhandled,
}

fn jr(code: u16, v: Value) -> Out {
    Out::R(StatusCode::from_u16(code).unwrap(), "application/json", v.to_string(), None)
}
fn detail(code: u16, msg: &str) -> Out {
    jr(code, json!({"detail": msg}))
}
fn busy() -> Out {
    jr(503, json!({"error": "database busy"}))
}
fn redis_err(e: &redis::RedisError) -> Out {
    if e.code().is_some() {
        jr(500, json!({"error": "cache error"}))
    } else {
        Out::Unhandled
    }
}

async fn rconn(app: &App) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
    match tokio::time::timeout(Duration::from_secs(5), app.redis.get_multiplexed_async_connection()).await {
        Ok(r) => r,
        Err(_) => Err(redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))),
    }
}

fn pyrepr_key(v: &Value) -> Option<String> {
    Some(match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => {
            if let Some(f) = n.as_f64().filter(|_| n.is_f64()) {
                if f.fract() == 0.0 && f.abs() < 1e16 {
                    format!("{:.1}", f)
                } else {
                    format!("{}", f)
                }
            } else {
                n.to_string()
            }
        }
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Null => "None".into(),
        _ => v.to_string(),
    })
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    let (neg, d) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let d = match d.split_once('.') {
        Some((a, b)) if b.chars().all(|c| c == '0') => a,
        Some(_) => return None,
        None => d,
    };
    if d.is_empty() || !d.chars().all(|c| c.is_ascii_digit()) || d.len() > 30 {
        return None;
    }
    let v: i128 = d.parse().ok()?;
    Some(if neg { -v } else { v })
}

fn parse_body(body: &[u8]) -> Option<Map<String, Value>> {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(m)) => Some(m),
        _ => None,
    }
}

async fn products(app: &App, query: &str) -> Out {
    let mut cat = "cat-1".to_string();
    for (k, v) in form_urlencoded::parse(query.as_bytes()) {
        if k == "category" {
            cat = v.into_owned();
        }
    }
    let (permit, c) = match app.pool.get().await {
        Ok(x) => x,
        Err(_) => return busy(),
    };
    let r = c
        .query(
            "SELECT id::bigint, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await;
    match r {
        Ok(rows) => {
            app.pool.put(c);
            drop(permit);
            let v: Vec<Value> = rows
                .iter()
                .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
                .collect();
            jr(200, Value::Array(v))
        }
        Err(e) => {
            eprintln!("db error: {e}");
            Out::Unhandled
        }
    }
}

async fn product(app: &App, raw: &str) -> Out {
    let pid = match parse_pid(raw) {
        Some(p) => p,
        None => {
            return jr(
                422,
                json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
                "msg":"Input should be a valid integer, unable to parse string as integer","input":raw}]}),
            )
        }
    };
    let (permit, c) = match app.pool.get().await {
        Ok(x) => x,
        Err(_) => return busy(),
    };
    if let Err(e) = c.simple_query("SELECT pg_sleep(0.05)").await {
        eprintln!("db error: {e}");
        return Out::Unhandled;
    }
    let r = if pid > i64::MAX as i128 || pid < i64::MIN as i128 {
        Ok(None)
    } else {
        c.query_opt(
            "SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1::bigint",
            &[&(pid as i64)],
        )
        .await
    };
    match r {
        Ok(row) => {
            app.pool.put(c);
            drop(permit);
            match row {
                None => detail(404, "Not Found"),
                Some(r) => jr(
                    200,
                    json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
                ),
            }
        }
        Err(e) => {
            eprintln!("db error: {e}");
            Out::Unhandled
        }
    }
}

async fn cart_post(app: &App, user: &str, body: &[u8]) -> Out {
    let b = match parse_body(body) {
        Some(b) => b,
        None => return Out::Unhandled,
    };
    let pid = match b.get("product_id") {
        Some(v) => pyrepr_key(v).unwrap(),
        None => return Out::Unhandled,
    };
    let mut c = match rconn(app).await {
        Ok(c) => c,
        Err(_) => return Out::Unhandled,
    };
    let key = format!("cart:{user}");
    let val = Value::Object(b).to_string();
    let r: Result<i64, _> = redis::cmd("HSET").arg(&key).arg(&pid).arg(&val).query_async(&mut c).await;
    if let Err(e) = r {
        return redis_err(&e);
    }
    let r: Result<i64, _> = redis::cmd("EXPIRE").arg(&key).arg(3600).query_async(&mut c).await;
    if let Err(e) = r {
        return redis_err(&e);
    }
    jr(200, json!({"ok": true}))
}

async fn cart_get(app: &App, user: &str) -> Out {
    let mut c = match rconn(app).await {
        Ok(c) => c,
        Err(_) => return Out::Unhandled,
    };
    let r: Result<Vec<(String, String)>, _> = redis::cmd("HGETALL").arg(format!("cart:{user}")).query_async(&mut c).await;
    match r {
        Err(e) => redis_err(&e),
        Ok(items) => {
            let mut m = Map::new();
            for (k, v) in items {
                match serde_json::from_str::<Value>(&v) {
                    Ok(x) => {
                        m.insert(k, x);
                    }
                    Err(_) => return Out::Unhandled,
                }
            }
            jr(200, Value::Object(m))
        }
    }
}

async fn order_post(app: &App, body: &[u8]) -> Out {
    let b = match parse_body(body) {
        Some(b) => b,
        None => return Out::Unhandled,
    };
    let (u, i) = match (b.get("user_id"), b.get("items")) {
        (Some(u), Some(i)) => (u.clone(), i.clone()),
        _ => return Out::Unhandled,
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": u, "items": i}).to_string();
    let mut c = match rconn(app).await {
        Ok(c) => c,
        Err(_) => return Out::Unhandled,
    };
    let r: Result<i64, _> = redis::cmd("LPUSH").arg("orders").arg(&order).query_async(&mut c).await;
    match r {
        Err(e) => redis_err(&e),
        Ok(_) => jr(202, json!({"id": id, "status": "queued"})),
    }
}

async fn receipt(app: &App, oid: &str) -> Out {
    let path = format!("{}/{}.txt", app.receipts, oid);
    if !std::path::Path::new(&path).exists() {
        return detail(404, "receipt not ready");
    }
    match tokio::fs::read(&path).await {
        Ok(b) => match String::from_utf8(b) {
            Ok(s) => Out::R(
                StatusCode::OK,
                "text/plain; charset=utf-8",
                s.replace("\r\n", "\n").replace('\r', "\n"),
                None,
            ),
            Err(_) => Out::Unhandled,
        },
        Err(_) => Out::Unhandled,
    }
}

async fn metrics(app: &App) -> Out {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in &m.lat {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let n = s.len();
            let i95 = ((n as f64 * 0.95) as isize - 1).rem_euclid(n as isize) as usize;
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0),
                       "errors": m.errors.get(route).copied().unwrap_or(0),
                       "p50_ms": r1(s[n / 2]), "p95_ms": r1(s[i95])}),
            );
        }
    }
    let q = async {
        let mut c = rconn(app).await?;
        let mut v = Vec::new();
        for k in ["orders", "orders:processing", "orders:failed"] {
            let n: i64 = redis::cmd("LLEN").arg(k).query_async(&mut c).await?;
            v.push(n);
        }
        Ok::<_, redis::RedisError>(v)
    }
    .await;
    out.insert(
        "queue".into(),
        match q {
            Ok(v) => json!({"orders_pending": v[0], "orders_processing": v[1], "orders_failed": v[2]}),
            Err(e) => json!({"error": e.to_string()}),
        },
    );
    jr(200, Value::Object(out))
}

#[derive(PartialEq, Clone, Copy)]
enum R {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrderPost,
    Receipt,
}

fn match_path(path: &str) -> Option<(Vec<R>, String)> {
    let segs: Vec<&str> = path.split('/').collect();
    if segs.len() < 2 || !segs[0].is_empty() {
        return None;
    }
    let s = &segs[1..];
    let ne = |x: &str| !x.is_empty();
    match s {
        ["health"] => Some((vec![R::Health], String::new())),
        ["metrics"] => Some((vec![R::Metrics], String::new())),
        ["products"] => Some((vec![R::Products], String::new())),
        ["products", p] if ne(p) => Some((vec![R::Product], p.to_string())),
        ["cart", u] if ne(u) => Some((vec![R::CartPost, R::CartGet], u.to_string())),
        ["orders"] => Some((vec![R::OrderPost], String::new())),
        ["orders", o, "receipt"] if ne(o) => Some((vec![R::Receipt], o.to_string())),
        _ => None,
    }
}

fn method_of(r: R) -> &'static str {
    match r {
        R::CartPost | R::OrderPost => "POST",
        _ => "GET",
    }
}

async fn dispatch(app: &App, req: Request<Body>, path: &str, query: &str) -> Out {
    let method = req.method().as_str().to_string();
    let m = match_path(path);
    let (routes, param) = match m {
        Some(x) => x,
        None => {
            if path.len() > 1 && path.ends_with('/') {
                let t = path.trim_end_matches('/');
                if match_path(t).is_some() {
                    let host = req
                        .headers()
                        .get(header::HOST)
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or("localhost")
                        .to_string();
                    let enc = percent_encoding::utf8_percent_encode(t, percent_encoding::NON_ALPHANUMERIC)
                        .to_string()
                        .replace("%2F", "/");
                    let q = if query.is_empty() { String::new() } else { format!("?{query}") };
                    return Out::R(StatusCode::TEMPORARY_REDIRECT, "", String::new(), Some(("location", format!("http://{host}{enc}{q}"))));
                }
            }
            return detail(404, "Not Found");
        }
    };
    let route = match routes.iter().find(|r| method_of(**r) == method) {
        Some(r) => *r,
        None => {
            return Out::R(
                StatusCode::METHOD_NOT_ALLOWED,
                "application/json",
                json!({"detail": "Method Not Allowed"}).to_string(),
                Some(("allow", method_of(routes[0]).to_string())),
            )
        }
    };
    match route {
        R::Health => jr(200, json!({"status": "ok"})),
        R::Metrics => metrics(app).await,
        R::Products => products(app, query).await,
        R::Product => product(app, &param).await,
        R::CartGet => cart_get(app, &param).await,
        R::Receipt => receipt(app, &param).await,
        R::CartPost | R::OrderPost => {
            let body = match to_bytes(req.into_body(), usize::MAX).await {
                Ok(b) => b,
                Err(_) => return Out::Unhandled,
            };
            if route == R::CartPost {
                cart_post(app, &param, &body).await
            } else {
                order_post(app, &body).await
            }
        }
    }
}

async fn handler(app: Arc<App>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let route = path.split('/').nth(1).map(|s| s.to_string()).filter(|s| !s.is_empty()).unwrap_or("root".into());
    let out = dispatch(&app, req, &path, &query).await;
    let (status, ct, body, extra) = match out {
        Out::R(s, ct, b, e) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let mut m = app.metrics.lock().unwrap();
            let l = m.lat.entry(route.clone()).or_default();
            if l.len() >= 500 {
                l.pop_front();
            }
            l.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if s.as_u16() >= 500 {
                *m.errors.entry(route).or_insert(0) += 1;
            }
            (s, ct, b, e)
        }
        Out::Unhandled => {
            *app.metrics.lock().unwrap().errors.entry(route).or_insert(0) += 1;
            (StatusCode::INTERNAL_SERVER_ERROR, "application/json", json!({"error":"internal error"}).to_string(), None)
        }
    };
    let mut b = Response::builder().status(status);
    if !ct.is_empty() {
        b = b.header(header::CONTENT_TYPE, ct);
    }
    if let Some((k, v)) = extra {
        if let Ok(hv) = HeaderValue::from_str(&v) {
            b = b.header(k, hv);
        }
    }
    b.body(Body::from(body)).unwrap()
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST", "db"))
        .port(env("DB_PORT", "5432").parse().unwrap_or(5432))
        .dbname(&env("DB_NAME", "shop"))
        .user(&env("DB_USER", "shop"))
        .password(env("DB_PASSWORD", "shop"))
        .connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let tmo: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let app = Arc::new(App {
        pool: Pool {
            dsn: cfg.clone(),
            sem: Arc::new(Semaphore::new(max)),
            idle: Mutex::new(vec![]),
            timeout: Duration::from_secs_f64(tmo),
        },
        redis: redis::Client::open(env("REDIS_URL", "redis://cache:6379/0")).expect("redis url"),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    // min_size=1: open one connection in the background
    let a2 = app.clone();
    tokio::spawn(async move {
        for _ in 0..30 {
            if let Ok(c) = connect(&a2.pool.dsn).await {
                a2.pool.put(c);
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    let a3 = app.clone();
    let router = Router::new().fallback(move |req: Request<Body>| {
        let a = a3.clone();
        async move { handler(a, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    eprintln!("api started");
    axum::serve(l, router).await.unwrap();
}
