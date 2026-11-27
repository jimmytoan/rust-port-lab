mod pyjson;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, ALLOW, CONTENT_TYPE, HOST, LOCATION};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, OwnedSemaphorePermit};

// ---------------------------------------------------------------- postgres pool
struct Pool {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
    total: std::sync::atomic::AtomicUsize,
}

struct Conn {
    client: Option<tokio_postgres::Client>,
    pool: Arc<Pool>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Conn {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if !c.is_closed() {
                if let Ok(mut v) = self.pool.idle.lock() {
                    v.push(c);
                }
            } else {
                self.pool.total.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }
}

struct PoolTimeout;

impl Pool {
    async fn get(self: &Arc<Self>) -> Result<Conn, PoolTimeout> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(PoolTimeout),
        };
        loop {
            let c = self.idle.lock().ok().and_then(|mut v| v.pop());
            if let Some(c) = c {
                return Ok(Conn { client: Some(c), pool: self.clone(), _permit: permit });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(PoolTimeout);
            }
            let attempt = tokio::time::timeout(remaining.min(Duration::from_secs(2)), self.cfg.connect(tokio_postgres::NoTls)).await;
            if let Ok(Ok((client, connection))) = attempt {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                self.total.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return Ok(Conn { client: Some(client), pool: self.clone(), _permit: permit });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(PoolTimeout);
            }
            tokio::time::sleep(remaining.min(Duration::from_millis(250))).await;
        }
    }
}

// ---------------------------------------------------------------- redis
struct Rds {
    client: redis::Client,
    conn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
}

enum RErr {
    Cache,    // server error reply (redis.exceptions.ResponseError)
    Internal, // anything else
}

impl Rds {
    async fn run<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, RErr> {
        let existing = self.conn.lock().await.clone();
        let mut c = match existing {
            Some(c) => c,
            None => {
                let cfg = redis::AsyncConnectionConfig::new()
                    .set_connection_timeout(Duration::from_secs(10))
                    .set_response_timeout(Duration::from_secs(3600));
                match self.client.get_multiplexed_async_connection_with_config(&cfg).await {
                    Ok(c) => {
                        *self.conn.lock().await = Some(c.clone());
                        c
                    }
                    Err(_) => return Err(RErr::Internal),
                }
            }
        };
        match cmd.query_async::<T>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => {
                if e.code().is_some() && !e.is_io_error() {
                    Err(RErr::Cache)
                } else {
                    *self.conn.lock().await = None;
                    Err(RErr::Internal)
                }
            }
        }
    }
}

// ---------------------------------------------------------------- state
#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    order: Vec<String>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Arc<Pool>,
    rds: Rds,
    receipts: String,
    metrics: Mutex<Metrics>,
}

struct Out {
    status: u16,
    ctype: Option<&'static str>,
    body: Vec<u8>,
    allow: Option<&'static str>,
    location: Option<String>,
}

enum Res {
    R(Out),
    Unhandled,
}

fn jout(status: u16, v: Value) -> Res {
    Res::R(Out { status, ctype: Some("application/json"), body: serde_json::to_vec(&v).unwrap_or_default(), allow: None, location: None })
}

fn internal() -> Res {
    jout(500, json!({"error": "internal error"}))
}

fn rerr(e: RErr) -> Res {
    match e {
        RErr::Cache => jout(500, json!({"error": "cache error"})),
        RErr::Internal => Res::Unhandled,
    }
}

// ---------------------------------------------------------------- routing
#[derive(Clone, Copy, PartialEq, Debug)]
enum Rt {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrdersPost,
    Receipt,
}

const ROUTES: [(&str, Rt, Method); 8] = [
    ("/health", Rt::Health, Method::GET),
    ("/metrics", Rt::Metrics, Method::GET),
    ("/products", Rt::Products, Method::GET),
    ("/products/{}", Rt::Product, Method::GET),
    ("/cart/{}", Rt::CartPost, Method::POST),
    ("/cart/{}", Rt::CartGet, Method::GET),
    ("/orders", Rt::OrdersPost, Method::POST),
    ("/orders/{}/receipt", Rt::Receipt, Method::GET),
];

fn path_match(pattern: &str, path: &str) -> Option<Option<String>> {
    let ps: Vec<&str> = pattern.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut param = None;
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            param = Some(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(param)
}

enum Matched {
    Full(Rt, Option<String>),
    Partial(&'static str),
    None,
}

fn matches(method: &Method, path: &str) -> Matched {
    let mut partial: Option<&'static str> = None;
    for (pat, rt, m) in ROUTES.iter() {
        if let Some(param) = path_match(pat, path) {
            if m == method {
                return Matched::Full(*rt, param);
            }
            if partial.is_none() {
                partial = Some(if *m == Method::GET { "GET" } else { "POST" });
            }
        }
    }
    match partial {
        Some(p) => Matched::Partial(p),
        None => Matched::None,
    }
}

// pydantic-core lax int parsing from a string
fn parse_py_int(s: &str) -> Option<i128> {
    let t = s.trim();
    let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return t.parse::<i128>().ok();
    }
    let f: f64 = t.parse().ok()?;
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e30 {
        return Some(f as i128);
    }
    None
}

fn query_param(q: Option<&str>, name: &str) -> Option<String> {
    let mut out = None;
    if let Some(q) = q {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            if k == name {
                out = Some(v.into_owned());
            }
        }
    }
    out
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

async fn dispatch(app: &Arc<App>, rt: Rt, param: Option<String>, query: Option<&str>, body: Bytes) -> Res {
    let param = param.unwrap_or_default();
    match rt {
        Rt::Health => jout(200, json!({"status": "ok"})),
        Rt::Metrics => metrics(app).await,
        Rt::Products => {
            let category = query_param(query, "category").unwrap_or_else(|| "cat-1".to_string());
            let conn = match app.pool.get().await {
                Ok(c) => c,
                Err(_) => return jout(503, json!({"error": "database busy"})),
            };
            let client = conn.client.as_ref().unwrap();
            let rows = match client
                .query("SELECT id::int8, name, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20", &[&category])
                .await
            {
                Ok(r) => r,
                Err(_) => return Res::Unhandled,
            };
            let mut arr = Vec::new();
            for r in rows {
                let id: Result<i64, _> = r.try_get(0);
                let name: Result<Option<String>, _> = r.try_get(1);
                let price: Result<Option<String>, _> = r.try_get(2);
                match (id, name, price) {
                    (Ok(id), Ok(name), Ok(Some(p))) => {
                        let f: f64 = match p.parse() {
                            Ok(f) => f,
                            Err(_) => return Res::Unhandled,
                        };
                        arr.push(json!({"id": id, "name": name, "price": f}));
                    }
                    _ => return Res::Unhandled,
                }
            }
            jout(200, Value::Array(arr))
        }
        Rt::Product => {
            let pid = match parse_py_int(&param) {
                Some(p) => p,
                None => {
                    return jout(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": param}]}),
                    )
                }
            };
            let conn = match app.pool.get().await {
                Ok(c) => c,
                Err(_) => return jout(503, json!({"error": "database busy"})),
            };
            let client = conn.client.as_ref().unwrap();
            if client.query("SELECT pg_sleep(0.05)", &[]).await.is_err() {
                return Res::Unhandled;
            }
            let row = if pid > i64::MAX as i128 || pid < i64::MIN as i128 {
                None
            } else {
                let pid = pid as i64;
                match client
                    .query_opt("SELECT id::int8, name, price::text, category FROM products WHERE id = $1::int8", &[&pid])
                    .await
                {
                    Ok(r) => r,
                    Err(_) => return Res::Unhandled,
                }
            };
            drop(conn);
            let row = match row {
                Some(r) => r,
                None => return jout(404, json!({"detail": "Not Found"})),
            };
            let id: Result<i64, _> = row.try_get(0);
            let name: Result<Option<String>, _> = row.try_get(1);
            let price: Result<Option<String>, _> = row.try_get(2);
            let cat: Result<Option<String>, _> = row.try_get(3);
            match (id, name, price, cat) {
                (Ok(id), Ok(name), Ok(Some(p)), Ok(cat)) => match p.parse::<f64>() {
                    Ok(f) => jout(200, json!({"id": id, "name": name, "price": f, "category": cat})),
                    Err(_) => Res::Unhandled,
                },
                _ => Res::Unhandled,
            }
        }
        Rt::CartPost => {
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(_) => return Res::Unhandled,
            };
            let pidv = match v.as_object().and_then(|o| o.get("product_id")) {
                Some(p) => p,
                None => return Res::Unhandled,
            };
            let field = pyjson::py_str(pidv);
            let dumped = pyjson::dumps(&v);
            let key = format!("cart:{}", param);
            let mut c = redis::cmd("HSET");
            c.arg(&key).arg(&field).arg(&dumped);
            if let Err(e) = app.rds.run::<redis::Value>(c).await {
                return rerr(e);
            }
            let mut c = redis::cmd("EXPIRE");
            c.arg(&key).arg(3600);
            if let Err(e) = app.rds.run::<redis::Value>(c).await {
                return rerr(e);
            }
            jout(200, json!({"ok": true}))
        }
        Rt::CartGet => {
            let mut c = redis::cmd("HGETALL");
            c.arg(format!("cart:{}", param));
            let items: Vec<(String, String)> = match app.rds.run(c).await {
                Ok(i) => i,
                Err(e) => return rerr(e),
            };
            let mut m = serde_json::Map::new();
            for (k, v) in items {
                match serde_json::from_str::<Value>(&v) {
                    Ok(v) => {
                        m.insert(k, v);
                    }
                    Err(_) => return Res::Unhandled,
                }
            }
            jout(200, Value::Object(m))
        }
        Rt::OrdersPost => {
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(_) => return Res::Unhandled,
            };
            let o = match v.as_object() {
                Some(o) => o,
                None => return Res::Unhandled,
            };
            let (uid, items) = match (o.get("user_id"), o.get("items")) {
                (Some(a), Some(b)) => (a.clone(), b.clone()),
                _ => return Res::Unhandled,
            };
            let id = uuid::Uuid::new_v4().to_string();
            let mut order = serde_json::Map::new();
            order.insert("id".into(), Value::String(id.clone()));
            order.insert("user_id".into(), uid);
            order.insert("items".into(), items);
            let dumped = pyjson::dumps(&Value::Object(order));
            let mut c = redis::cmd("LPUSH");
            c.arg("orders").arg(dumped);
            if let Err(e) = app.rds.run::<redis::Value>(c).await {
                return rerr(e);
            }
            jout(202, json!({"id": id, "status": "queued"}))
        }
        Rt::Receipt => {
            let path = if app.receipts.ends_with('/') { format!("{}{}.txt", app.receipts, param) } else { format!("{}/{}.txt", app.receipts, param) };
            if param.contains('\0') || !std::path::Path::new(&path).exists() {
                return jout(404, json!({"detail": "receipt not ready"}));
            }
            let data = match tokio::fs::read(&path).await {
                Ok(d) => d,
                Err(_) => return Res::Unhandled,
            };
            let s = match String::from_utf8(data) {
                Ok(s) => s,
                Err(_) => return Res::Unhandled,
            };
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Res::R(Out { status: 200, ctype: Some("text/plain; charset=utf-8"), body: s.into_bytes(), allow: None, location: None })
        }
    }
}

async fn metrics(app: &Arc<App>) -> Res {
    let mut out = serde_json::Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for route in &m.order {
            let samples = &m.lat[route];
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
            };
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0), "errors": m.errors.get(route).copied().unwrap_or(0), "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let mut q = serde_json::Map::new();
    let mut err: Option<String> = None;
    for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        let mut c = redis::cmd("LLEN");
        c.arg(key);
        match app.rds.run::<i64>(c).await {
            Ok(n) => {
                q.insert(k.into(), json!(n));
            }
            Err(_) => {
                err = Some("redis error".into());
                break;
            }
        }
    }
    match err {
        Some(e) => out.insert("queue".into(), json!({"error": e})),
        None => out.insert("queue".into(), Value::Object(q)),
    };
    jout(200, Value::Object(out))
}

async fn handle(app: Arc<App>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().map(|s| s.to_string());
    let host = req.headers().get(HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost").to_string();
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };
    let path = decode(&raw_path);
    let route = path.split('/').nth(1).filter(|s| !s.is_empty()).unwrap_or("root").to_string();

    let res = match matches(&method, &path) {
        Matched::Full(rt, param) => dispatch(&app, rt, param, query.as_deref(), body).await,
        Matched::Partial(allow) => Res::R(Out {
            status: 405,
            ctype: Some("application/json"),
            body: br#"{"detail":"Method Not Allowed"}"#.to_vec(),
            allow: Some(allow),
            location: None,
        }),
        Matched::None => {
            let alt = if path != "/" {
                if let Some(p) = path.strip_suffix('/') { Some(p.to_string()) } else { Some(format!("{}/", path)) }
            } else {
                None
            };
            let redirect = alt.filter(|a| {
                ROUTES.iter().any(|(pat, _, _)| path_match(pat, a).is_some())
            });
            match redirect {
                Some(_) => {
                    let np = if raw_path.ends_with('/') { raw_path[..raw_path.len() - 1].to_string() } else { format!("{}/", raw_path) };
                    let loc = match &query {
                        Some(q) => format!("http://{}{}?{}", host, np, q),
                        None => format!("http://{}{}", host, np),
                    };
                    Res::R(Out { status: 307, ctype: None, body: vec![], allow: None, location: Some(loc) })
                }
                None => jout(404, json!({"detail": "Not Found"})),
            }
        }
    };

    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let out = match res {
        Res::R(o) => {
            let mut m = app.metrics.lock().unwrap();
            if !m.lat.contains_key(&route) {
                m.order.push(route.clone());
            }
            let l = m.lat.entry(route.clone()).or_default();
            if l.len() >= 500 {
                l.pop_front();
            }
            l.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if o.status >= 500 {
                *m.errors.entry(route.clone()).or_insert(0) += 1;
            }
            o
        }
        Res::Unhandled => {
            let mut m = app.metrics.lock().unwrap();
            *m.errors.entry(route.clone()).or_insert(0) += 1;
            match internal() {
                Res::R(o) => o,
                _ => unreachable!(),
            }
        }
    };
    let mut resp = Response::new(Full::new(Bytes::from(out.body)));
    *resp.status_mut() = StatusCode::from_u16(out.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if let Some(ct) = out.ctype {
        resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(ct));
    }
    if let Some(a) = out.allow {
        resp.headers_mut().insert(ALLOW, HeaderValue::from_static(a));
    }
    if let Some(l) = out.location {
        if let Ok(v) = HeaderValue::from_str(&l) {
            resp.headers_mut().insert(LOCATION, v);
        }
    }
    Ok(resp)
}

// `python -c "...urlopen('http://localhost:8000/health')"` compatibility for the unchanged compose healthcheck.
fn healthcheck_shim(args: &[String]) -> i32 {
    use std::io::{Read, Write};
    let code = args.iter().skip(1).find(|a| a.contains("http://")).cloned().unwrap_or_default();
    let start = match code.find("http://") {
        Some(s) => s + 7,
        None => return 1,
    };
    let rest: String = code[start..].chars().take_while(|c| !matches!(c, '\'' | '"' | ')' | ' ')).collect();
    let (hostport, path) = match rest.find('/') {
        Some(i) => (rest[..i].to_string(), rest[i..].to_string()),
        None => (rest.clone(), "/".to_string()),
    };
    let hp = if hostport.contains(':') { hostport.clone() } else { format!("{}:80", hostport) };
    let addr = std::net::ToSocketAddrs::to_socket_addrs(&hp).ok().and_then(|mut a| a.next());
    let Some(addr) = addr else { return 1 };
    let Ok(mut s) = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(2)) else { return 1 };
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = write!(s, "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", path, hostport);
    let mut buf = String::new();
    let _ = s.read_to_string(&mut buf);
    let status: u16 = buf.split(' ').nth(1).and_then(|x| x.parse().ok()).unwrap_or(500);
    if status < 400 { 0 } else { 1 }
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let prog = args[0].rsplit('/').next().unwrap_or("").to_string();
    if prog.starts_with("python") {
        std::process::exit(healthcheck_shim(&args));
    }
    let must = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k));
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&must("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&must("DB_NAME"));
    cfg.user(&must("DB_USER"));
    cfg.password(must("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pool = Arc::new(Pool {
        cfg,
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(Vec::new()),
        timeout: Duration::from_secs_f64(pool_timeout),
        total: std::sync::atomic::AtomicUsize::new(0),
    });
    // psycopg_pool min_size=1: keep one connection open in the background.
    {
        let pool = pool.clone();
        tokio::spawn(async move {
            loop {
                if pool.total.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    if let Ok(Ok((client, connection))) =
                        tokio::time::timeout(Duration::from_secs(2), pool.cfg.connect(tokio_postgres::NoTls)).await
                    {
                        tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        if pool.total.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                            if let Ok(mut v) = pool.idle.lock() {
                                v.push(client);
                            }
                        } else {
                            pool.total.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
    }
    let client = redis::Client::open(must("REDIS_URL")).expect("REDIS_URL");
    let app = Arc::new(App {
        pool,
        rds: Rds { client, conn: tokio::sync::Mutex::new(None) },
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    eprintln!("api started pool_max={}", pool_max);
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(s) => s,
            Err(_) => continue,
        };
        let app = app.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| handle(app.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
        });
    }
}
