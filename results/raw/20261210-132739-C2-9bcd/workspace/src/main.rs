mod pyjson;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

// ---------------------------------------------------------------- output type
enum Out {
    Json(u16, String),
    Text(u16, String),
    Redirect(String),
    NotAllowed(&'static str),
}

fn jv(status: u16, v: Value) -> Out {
    Out::Json(status, pyjson::to_string(&v, true))
}

fn detail(status: u16, msg: &str) -> Out {
    jv(status, json!({ "detail": msg }))
}

/// Err(()) == unhandled exception (FastAPI: 500 {"error":"internal error"}, counted only in `errors`).
type Res = Result<Out, ()>;

// ---------------------------------------------------------------- pool (psycopg_pool emulation)
struct Pool {
    cfg: tokio_postgres::Config,
    sem: Semaphore,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct Conn<'a> {
    pool: &'a Pool,
    client: Option<tokio_postgres::Client>,
    _permit: tokio::sync::SemaphorePermit<'a>,
}

impl Drop for Conn<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if !c.is_closed() {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}

enum PoolErr {
    Timeout,
}

impl Pool {
    async fn get(&self) -> Result<Conn<'_>, PoolErr> {
        let fut = async {
            loop {
                let permit = self.sem.acquire().await.unwrap();
                loop {
                    let c = self.idle.lock().unwrap().pop();
                    match c {
                        // like psycopg_pool: no liveness check on checkout; a dead idle
                        // connection fails its first query (500) and is discarded on return
                        Some(c) => {
                            return Conn { pool: self, client: Some(c), _permit: permit };
                        }
                        None => break,
                    }
                }
                let r = tokio::time::timeout(Duration::from_secs(2), self.cfg.connect(tokio_postgres::NoTls)).await;
                if let Ok(Ok((client, connection))) = r {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    return Conn { pool: self, client: Some(client), _permit: permit };
                }
                drop(permit);
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        };
        tokio::time::timeout(self.timeout, fut).await.map_err(|_| PoolErr::Timeout)
    }
}

// ---------------------------------------------------------------- redis
struct Cache {
    client: redis::Client,
    conn: tokio::sync::Mutex<Vec<redis::aio::MultiplexedConnection>>,
}

enum CacheErr {
    Response, // server replied with an error (redis ResponseError)
    Other,
}

impl Cache {
    async fn run<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, CacheErr> {
        // one in-flight command per connection, like redis-py's connection pool
        let idle = self.conn.lock().await.pop();
        let mut conn = match idle {
            Some(c) => c,
            None => match self.client.get_multiplexed_async_connection().await {
                Ok(c) => c,
                Err(_) => return Err(CacheErr::Other),
            },
        };
        match cmd.query_async::<T>(&mut conn).await {
            Ok(v) => {
                self.conn.lock().await.push(conn);
                Ok(v)
            }
            Err(e) => {
                use redis::ErrorKind::*;
                if matches!(e.kind(), ResponseError | TypeError | ExtensionError) && e.code().is_some() {
                    self.conn.lock().await.push(conn);
                    Err(CacheErr::Response)
                } else {
                    Err(CacheErr::Other)
                }
            }
        }
    }
}

fn cache_res<T>(r: Result<T, CacheErr>) -> Result<T, Out> {
    match r {
        Ok(v) => Ok(v),
        Err(CacheErr::Response) => Err(jv(500, json!({ "error": "cache error" }))),
        Err(CacheErr::Other) => Err(Out::Json(0, String::new())), // sentinel: unhandled
    }
}

// ---------------------------------------------------------------- state / metrics
#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    cache: Cache,
    receipts_dir: String,
    metrics: Mutex<Metrics>,
}

// ---------------------------------------------------------------- helpers
fn pct_decode(s: &[u8], plus: bool) -> String {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    let hex = |b: u8| (b as char).to_digit(16);
    while i < s.len() {
        let b = s[i];
        if b == b'%' && i + 2 < s.len() + 0 && hex(s[i + 1]).is_some() && hex(s[i + 2]).is_some() {
            out.push((hex(s[i + 1]).unwrap() * 16 + hex(s[i + 2]).unwrap()) as u8);
            i += 3;
            continue;
        }
        if b == b'+' && plus {
            out.push(b' ');
        } else {
            out.push(b);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_last(q: &str, name: &str) -> Option<String> {
    let mut found = None;
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = match part.split_once('=') {
            Some((k, v)) => (k, v),
            None => (part, ""),
        };
        if pct_decode(k.as_bytes(), true) == name {
            found = Some(pct_decode(v.as_bytes(), true));
        }
    }
    found
}

#[derive(Clone, Copy, PartialEq)]
enum H {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrderPost,
    Receipt,
}

// Route table in definition order (matters for the 405 Allow quirk).
fn routes() -> Vec<(H, &'static str, &'static [&'static str])> {
    vec![
        (H::Health, "GET", &["health"]),
        (H::Metrics, "GET", &["metrics"]),
        (H::Products, "GET", &["products"]),
        (H::Product, "GET", &["products", "*"]),
        (H::CartPost, "POST", &["cart", "*"]),
        (H::CartGet, "GET", &["cart", "*"]),
        (H::OrderPost, "POST", &["orders"]),
        (H::Receipt, "GET", &["orders", "*", "receipt"]),
    ]
}

enum M {
    Full(H),
    Partial(&'static str),
    None,
}

fn match_path(method: &str, path: &str) -> M {
    let segs: Vec<&str> = path.strip_prefix('/').map(|p| p.split('/').collect()).unwrap_or_default();
    let mut partial: Option<&'static str> = None;
    for (h, m, pat) in routes() {
        if pat.len() != segs.len() {
            continue;
        }
        let ok = pat.iter().zip(&segs).all(|(p, s)| if *p == "*" { !s.is_empty() } else { p == s });
        if !ok {
            continue;
        }
        if m == method {
            return M::Full(h);
        }
        if partial.is_none() {
            partial = Some(m);
        }
    }
    match partial {
        Some(m) => M::Partial(m),
        None => M::None,
    }
}

fn parse_pid(s: &str) -> Option<Result<i64, ()>> {
    // pydantic lax int parsing from str. Some(Ok(v)) = value, Some(Err) = beyond i64, None = invalid
    let t = s.trim();
    let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return Some(t.parse::<i64>().map_err(|_| ()));
    }
    if let Ok(f) = t.parse::<f64>() {
        if f.is_finite() && f.fract() == 0.0 && !t.contains(|c: char| c.is_alphabetic() && c != 'e' && c != 'E') {
            if f.abs() < 9.2e18 {
                return Some(Ok(f as i64));
            }
            return Some(Err(()));
        }
    }
    None
}

// ---------------------------------------------------------------- handlers
async fn dispatch(app: Arc<App>, h: H, path: String, query: String, body: Bytes) -> Res {
    let segs: Vec<&str> = path.split('/').collect();
    match h {
        H::Health => Ok(jv(200, json!({ "status": "ok" }))),
        H::Metrics => Ok(metrics(&app).await),
        H::Products => {
            let category = query_last(&query, "category").unwrap_or_else(|| "cat-1".into());
            let conn = match app.pool.get().await {
                Ok(c) => c,
                Err(PoolErr::Timeout) => return Ok(jv(503, json!({ "error": "database busy" }))),
            };
            let rows = conn
                .client
                .as_ref()
                .unwrap()
                .query(
                    "SELECT id::int8, name, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&category],
                )
                .await
                .map_err(|_| ())?;
            let mut arr = Vec::new();
            for r in rows {
                let id: i64 = r.try_get(0).map_err(|_| ())?;
                let name: String = r.try_get(1).map_err(|_| ())?;
                let price: f64 = r.try_get(2).map_err(|_| ())?;
                arr.push(json!({ "id": id, "name": name, "price": price }));
            }
            Ok(jv(200, Value::Array(arr)))
        }
        H::Product => {
            let raw = segs[2];
            let pid = match parse_pid(raw) {
                Some(p) => p,
                None => {
                    return Ok(jv(
                        422,
                        json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
                        "msg":"Input should be a valid integer, unable to parse string as an integer","input":raw}]}),
                    ))
                }
            };
            let conn = match app.pool.get().await {
                Ok(c) => c,
                Err(PoolErr::Timeout) => return Ok(jv(503, json!({ "error": "database busy" }))),
            };
            let cl = conn.client.as_ref().unwrap();
            cl.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| ())?;
            let row = match pid {
                Ok(p) => cl
                    .query_opt("SELECT id::int8, name, price::float8, category FROM products WHERE id = $1::int8", &[&p])
                    .await
                    .map_err(|_| ())?,
                Err(()) => None,
            };
            match row {
                None => Ok(detail(404, "Not Found")),
                Some(r) => {
                    let id: i64 = r.try_get(0).map_err(|_| ())?;
                    let name: String = r.try_get(1).map_err(|_| ())?;
                    let price: f64 = r.try_get(2).map_err(|_| ())?;
                    let cat: String = r.try_get(3).map_err(|_| ())?;
                    Ok(jv(200, json!({ "id": id, "name": name, "price": price, "category": cat })))
                }
            }
        }
        H::CartPost => {
            let v: Value = serde_json::from_slice(&body).map_err(|_| ())?;
            let pidv = v.as_object().and_then(|o| o.get("product_id")).ok_or(())?;
            let key = format!("cart:{}", segs[2]);
            let field = pyjson::py_str(pidv);
            let val = pyjson::to_string(&v, false);
            if let Err(o) = cache_res(app.cache.run::<i64>(redis::cmd("HSET").arg(&key).arg(&field).arg(&val)).await) {
                return conv(o);
            }
            if let Err(o) = cache_res(app.cache.run::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600)).await) {
                return conv(o);
            }
            Ok(jv(200, json!({ "ok": true })))
        }
        H::CartGet => {
            let key = format!("cart:{}", segs[2]);
            let items: Vec<(String, String)> =
                match cache_res(app.cache.run::<Vec<(String, String)>>(redis::cmd("HGETALL").arg(&key)).await) {
                    Ok(v) => v,
                    Err(o) => return conv(o),
                };
            let mut m = serde_json::Map::new();
            for (k, v) in items {
                m.insert(k, serde_json::from_str::<Value>(&v).map_err(|_| ())?);
            }
            Ok(jv(200, Value::Object(m)))
        }
        H::OrderPost => {
            let v: Value = serde_json::from_slice(&body).map_err(|_| ())?;
            let o = v.as_object().ok_or(())?;
            let user = o.get("user_id").ok_or(())?;
            let items = o.get("items").ok_or(())?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({ "id": id, "user_id": user, "items": items });
            let s = pyjson::to_string(&order, false);
            if let Err(o) = cache_res(app.cache.run::<i64>(redis::cmd("LPUSH").arg("orders").arg(&s)).await) {
                return conv(o);
            }
            Ok(jv(202, json!({ "id": id, "status": "queued" })))
        }
        H::Receipt => {
            let p = format!("{}/{}.txt", app.receipts_dir, segs[2]);
            if tokio::fs::metadata(&p).await.is_err() {
                return Ok(detail(404, "receipt not ready"));
            }
            let bytes = tokio::fs::read(&p).await.map_err(|_| ())?;
            let s = String::from_utf8(bytes).map_err(|_| ())?;
            Ok(Out::Text(200, s.replace("\r\n", "\n").replace('\r', "\n")))
        }
    }
}

fn conv(o: Out) -> Res {
    if let Out::Json(0, _) = o {
        Err(())
    } else {
        Ok(o)
    }
}

async fn metrics(app: &App) -> Out {
    let mut out = serde_json::Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in &m.lat {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let n = s.len() as i64;
                let i95 = ((n as f64 * 0.95) as i64 - 1).rem_euclid(n) as usize;
                (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
            };
            out.insert(
                route.clone(),
                json!({
                    "count": m.count.get(route).copied().unwrap_or(0),
                    "errors": m.errors.get(route).copied().unwrap_or(0),
                    "p50_ms": p50,
                    "p95_ms": p95,
                }),
            );
        }
    }
    let mut q = serde_json::Map::new();
    let mut failed = None;
    for (name, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match app.cache.run::<i64>(redis::cmd("LLEN").arg(key)).await {
            Ok(n) => {
                q.insert(name.into(), json!(n));
            }
            Err(e) => {
                failed = Some(match e {
                    CacheErr::Response => "redis error",
                    CacheErr::Other => "connection error",
                });
                break;
            }
        }
    }
    match failed {
        Some(e) => out.insert("queue".into(), json!({ "error": e })),
        None => out.insert("queue".into(), Value::Object(q)),
    };
    jv(200, Value::Object(out))
}

fn build(out: Out, allow_hdr: bool) -> Response {
    let _ = allow_hdr;
    let mut r = Response::builder();
    match out {
        Out::Json(s, b) => r
            .status(s)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(b)),
        Out::Text(s, b) => r
            .status(s)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(b)),
        Out::Redirect(loc) => r.status(307).header(header::LOCATION, loc).body(Body::empty()),
        Out::NotAllowed(allow) => r
            .status(405)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ALLOW, allow)
            .body(Body::from(r#"{"detail":"Method Not Allowed"}"#)),
    }
    .unwrap_or_else(|_| Response::new(Body::empty()))
}

async fn handle(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let path = pct_decode(raw_path.as_bytes(), false);
    let route = match path.split('/').nth(1) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => "root".to_string(),
    };
    let start = Instant::now();
    let body = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(_) => Bytes::new(),
    };

    let res: Res = match match_path(&method, &path) {
        M::Full(h) => {
            let app2 = app.clone();
            let (p, q) = (path.clone(), query.clone());
            match tokio::spawn(async move { dispatch(app2, h, p, q, body).await }).await {
                Ok(r) => r,
                Err(_) => Err(()),
            }
        }
        M::Partial(m) => Ok(Out::NotAllowed(m)),
        M::None => {
            let alt = if path != "/" {
                Some(if path.ends_with('/') { path.trim_end_matches('/').to_string() } else { format!("{}/", path) })
            } else {
                None
            };
            match alt {
                Some(a) if !matches!(match_path(&method, &a), M::None) => {
                    let q = if query.is_empty() { String::new() } else { format!("?{}", query) };
                    Ok(Out::Redirect(format!("http://{}{}{}", host, a, q)))
                }
                _ => Ok(detail(404, "Not Found")),
            }
        }
    };

    match res {
        Err(()) => {
            *app.metrics.lock().unwrap().errors.entry(route).or_insert(0) += 1;
            eprintln!("unhandled error: {} {}", method, path);
            build(jv(500, json!({ "error": "internal error" })), false)
        }
        Ok(out) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let status = match &out {
                Out::Json(s, _) | Out::Text(s, _) => *s,
                Out::Redirect(_) => 307,
                Out::NotAllowed(_) => 405,
            };
            {
                let mut m = app.metrics.lock().unwrap();
                let d = m.lat.entry(route.clone()).or_default();
                if d.len() >= 500 {
                    d.pop_front();
                }
                d.push_back(ms);
                *m.count.entry(route.clone()).or_insert(0) += 1;
                if status >= 500 {
                    *m.errors.entry(route).or_insert(0) += 1;
                }
            }
            build(out, true)
        }
    }
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let must = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k));
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&must("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&must("DB_NAME"));
    cfg.user(&must("DB_USER"));
    cfg.password(must("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let client = redis::Client::open(must("REDIS_URL")).expect("REDIS_URL");
    let app = Arc::new(App {
        pool: Pool {
            cfg,
            sem: Semaphore::new(pool_max),
            idle: Mutex::new(Vec::new()),
            timeout: Duration::from_secs_f64(timeout),
        },
        cache: Cache { client, conn: tokio::sync::Mutex::new(Vec::new()) },
        receipts_dir: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    // min_size=1: open one connection eagerly (failure is not fatal)
    let a2 = app.clone();
    tokio::spawn(async move {
        if let Ok(c) = a2.pool.get().await {
            drop(c);
        }
    });
    let router = Router::new().fallback(handle).with_state(app);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    axum::serve(listener, router).await.expect("serve");
    let _ = StatusCode::OK;
}
