//! shopfront api (Rust port of the FastAPI service). See PORT_NOTES.md.

mod pyrepr;

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, ALLOW, CONTENT_TYPE, LOCATION};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use tokio::sync::Semaphore;

const OPENAPI: &str = include_str!("static/openapi.json.body");
const DOCS: &str = include_str!("static/docs.body");
const OAUTH2: &str = include_str!("static/oauth2-redirect.body");
const REDOC: &str = include_str!("static/redoc.body");

fn env_or(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn log(level: &str, msg: &str) {
    eprintln!("{} api {}", level, msg);
}

// ---------------------------------------------------------------- responses
struct Resp {
    status: u16,
    ctype: Option<&'static str>,
    body: Vec<u8>,
    allow: Option<&'static str>,
    location: Option<String>,
}

impl Resp {
    fn json(status: u16, v: Value) -> Resp {
        Resp {
            status,
            ctype: Some("application/json"),
            body: serde_json::to_vec(&v).unwrap_or_default(),
            allow: None,
            location: None,
        }
    }
    fn text(status: u16, ctype: &'static str, body: Vec<u8>) -> Resp {
        Resp { status, ctype: Some(ctype), body, allow: None, location: None }
    }
    fn detail(status: u16, d: &str) -> Resp {
        Resp::json(status, json!({ "detail": d }))
    }
}

/// Handler failure: `Raised` models an exception that reaches the catch-all handler
/// (metrics middleware sees an exception, not a response).
enum Fail {
    Raised,
    Handled(Resp),
}
type HResult = Result<Resp, Fail>;

fn internal() -> Fail {
    Fail::Raised
}

// ---------------------------------------------------------------- metrics
#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

// ---------------------------------------------------------------- postgres pool
struct Conn {
    client: tokio_postgres::Client,
    list: Option<tokio_postgres::Statement>,
    one: Option<tokio_postgres::Statement>,
}

struct Pool {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<Conn>>,
    timeout: Duration,
    max: usize,
}

struct Lease {
    conn: Option<Conn>,
    pool: Arc<Pool>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    broken: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            if !self.broken {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}

async fn connect(cfg: &tokio_postgres::Config) -> Result<Conn, tokio_postgres::Error> {
    let (client, connection) = cfg.connect(tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(Conn { client, list: None, one: None })
}

enum PoolErr {
    Timeout,
}

impl Pool {
    async fn acquire(self: &Arc<Self>) -> Result<Lease, PoolErr> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(PoolErr::Timeout),
        };
        let idle = self.idle.lock().unwrap().pop();
        let conn = match idle {
            Some(c) => c,
            None => loop {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(PoolErr::Timeout);
                }
                match tokio::time::timeout(left, connect(&self.cfg)).await {
                    Ok(Ok(c)) => break c,
                    Ok(Err(_)) => {
                        let left = deadline.saturating_duration_since(Instant::now());
                        tokio::time::sleep(left.min(Duration::from_millis(100))).await;
                    }
                    Err(_) => return Err(PoolErr::Timeout),
                }
            },
        };
        Ok(Lease { conn: Some(conn), pool: self.clone(), _permit: permit, broken: false })
    }
}

// ---------------------------------------------------------------- redis
struct Rds {
    client: redis::Client,
    conn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
}

impl Rds {
    async fn run<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> redis::RedisResult<T> {
        let mut last = None;
        for _ in 0..2 {
            let conn = {
                let mut g = self.conn.lock().await;
                match g.as_ref() {
                    Some(c) => c.clone(),
                    None => match self.client.get_multiplexed_async_connection().await {
                        Ok(c) => {
                            *g = Some(c.clone());
                            c
                        }
                        Err(e) => return Err(e),
                    },
                }
            };
            let mut conn = conn;
            match cmd.query_async::<T>(&mut conn).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    if e.is_io_error() || e.is_connection_dropped() {
                        *self.conn.lock().await = None;
                        last = Some(e);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Err(last.unwrap())
    }
}

/// redis.exceptions.ResponseError -> handled (500 "cache error"); anything else -> unhandled.
fn redis_fail(e: redis::RedisError) -> Fail {
    let server_side = e.code().is_some() || e.kind() == redis::ErrorKind::ResponseError;
    if server_side && !e.is_io_error() {
        log("ERROR", &format!("redis error: {}", e));
        Fail::Handled(Resp::json(500, json!({"error": "cache error"})))
    } else {
        Fail::Raised
    }
}

// ---------------------------------------------------------------- state
struct App {
    pool: Arc<Pool>,
    rds: Rds,
    metrics: Mutex<Metrics>,
    receipts_dir: String,
}

// ---------------------------------------------------------------- routing
#[derive(Clone, Copy, PartialEq)]
enum R {
    Openapi,
    Docs,
    Oauth,
    Redoc,
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrdersPost,
    Receipt,
}

struct RouteDef {
    id: R,
    pattern: &'static str,
    methods: &'static [&'static str],
    allow: &'static str,
}

const ROUTES: &[RouteDef] = &[
    RouteDef { id: R::Openapi, pattern: "/openapi.json", methods: &["GET", "HEAD"], allow: "HEAD, GET" },
    RouteDef { id: R::Docs, pattern: "/docs", methods: &["GET", "HEAD"], allow: "HEAD, GET" },
    RouteDef { id: R::Oauth, pattern: "/docs/oauth2-redirect", methods: &["GET", "HEAD"], allow: "HEAD, GET" },
    RouteDef { id: R::Redoc, pattern: "/redoc", methods: &["GET", "HEAD"], allow: "HEAD, GET" },
    RouteDef { id: R::Health, pattern: "/health", methods: &["GET"], allow: "GET" },
    RouteDef { id: R::Metrics, pattern: "/metrics", methods: &["GET"], allow: "GET" },
    RouteDef { id: R::Products, pattern: "/products", methods: &["GET"], allow: "GET" },
    RouteDef { id: R::Product, pattern: "/products/{}", methods: &["GET"], allow: "GET" },
    RouteDef { id: R::CartPost, pattern: "/cart/{}", methods: &["POST"], allow: "POST" },
    RouteDef { id: R::CartGet, pattern: "/cart/{}", methods: &["GET"], allow: "GET" },
    RouteDef { id: R::OrdersPost, pattern: "/orders", methods: &["POST"], allow: "POST" },
    RouteDef { id: R::Receipt, pattern: "/orders/{}/receipt", methods: &["GET"], allow: "GET" },
];

/// Match a decoded path against a pattern whose `{}` segments are `[^/]+`.
fn match_path(pattern: &str, path: &str) -> Option<Vec<String>> {
    let ps: Vec<&str> = pattern.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut params = Vec::new();
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            params.push(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(params)
}

enum Routed {
    Full(R, Vec<String>),
    Partial(&'static str),
    Redirect(String),
    NotFound,
}

fn route(method: &str, path: &str) -> Routed {
    let mut partial: Option<&'static str> = None;
    for r in ROUTES {
        if let Some(params) = match_path(r.pattern, path) {
            if r.methods.contains(&method) {
                return Routed::Full(r.id, params);
            } else if partial.is_none() {
                partial = Some(r.allow);
            }
        }
    }
    if let Some(a) = partial {
        return Routed::Partial(a);
    }
    if path != "/" {
        let alt = if path.ends_with('/') { path.trim_end_matches('/').to_string() } else { format!("{}/", path) };
        if ROUTES.iter().any(|r| match_path(r.pattern, &alt).is_some()) {
            return Routed::Redirect(alt);
        }
    }
    Routed::NotFound
}

// ---------------------------------------------------------------- pydantic int parsing
enum PInt {
    Fits(i64),
    Big,
}

fn parse_pint(s: &str) -> Result<PInt, &'static str> {
    const BAD: &str = "int_parsing";
    let t = s.trim();
    if t.len() > 4300 {
        return Err("int_parsing_size");
    }
    let (neg, rest) = match t.as_bytes().first() {
        Some(b'+') => (false, &t[1..]),
        Some(b'-') => (true, &t[1..]),
        _ => (false, t),
    };
    let (ip, frac) = match rest.find('.') {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b == b'0') {
            return Err(BAD);
        }
    }
    let b = ip.as_bytes();
    if b.is_empty() || b[0] == b'_' || b[b.len() - 1] == b'_' || ip.contains("__") {
        return Err(BAD);
    }
    if !b.iter().all(|c| c.is_ascii_digit() || *c == b'_') {
        return Err(BAD);
    }
    let digits: String = ip.chars().filter(|c| *c != '_').collect();
    let digits = digits.trim_start_matches('0');
    if digits.len() > 19 {
        return Ok(PInt::Big);
    }
    let txt = if digits.is_empty() { "0".to_string() } else { digits.to_string() };
    match txt.parse::<i128>() {
        Ok(v) => {
            let v = if neg { -v } else { v };
            match i64::try_from(v) {
                Ok(x) => Ok(PInt::Fits(x)),
                Err(_) => Ok(PInt::Big),
            }
        }
        Err(_) => Ok(PInt::Big),
    }
}

// ---------------------------------------------------------------- handlers
fn health() -> HResult {
    Ok(Resp::json(200, json!({"status": "ok"})))
}

fn pool_timeout(app: &App) -> Fail {
    log(
        "ERROR",
        &format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", app.pool.timeout.as_secs_f64(), app.pool.max),
    );
    Fail::Handled(Resp::json(503, json!({"error": "database busy"})))
}

fn num(f: f64) -> Value {
    match serde_json::Number::from_f64(f) {
        Some(n) => Value::Number(n),
        None => Value::Null,
    }
}

async fn products(app: &Arc<App>, query: Option<&str>) -> HResult {
    let mut category = "cat-1".to_string();
    if let Some(q) = query {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            if k == "category" {
                category = v.into_owned();
            }
        }
    }
    let mut lease = app.pool.acquire().await.map_err(|_| pool_timeout(app))?;
    let res = async {
        let c = lease.conn.as_mut().unwrap();
        if c.list.is_none() {
            // `price_s` alias keeps ORDER BY on the real column (index products_category_price_idx).
            c.list = Some(
                c.client
                    .prepare("SELECT id::int8, name, price::text AS price_s FROM products WHERE category = $1 ORDER BY price LIMIT 20")
                    .await?,
            );
        }
        let st = c.list.clone().unwrap();
        c.client.query(&st, &[&category]).await
    }
    .await;
    let rows = match res {
        Ok(r) => r,
        Err(e) => {
            lease.broken = true;
            log("ERROR", &format!("db error: {}", e));
            return Err(internal());
        }
    };
    drop(lease);
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let id: i64 = r.try_get(0).map_err(|_| internal())?;
        let name: Option<String> = r.try_get(1).map_err(|_| internal())?;
        let price: Option<String> = r.try_get(2).map_err(|_| internal())?;
        let price = price.and_then(|p| p.parse::<f64>().ok()).ok_or_else(internal)?;
        out.push(json!({"id": id, "name": name, "price": num(price)}));
    }
    Ok(Resp::json(200, Value::Array(out)))
}

async fn product(app: &Arc<App>, pid: &str) -> HResult {
    let id = match parse_pint(pid) {
        Ok(v) => v,
        Err(t) => {
            let msg = if t == "int_parsing_size" {
                "Unable to parse input string as an integer, exceeded maximum size"
            } else {
                "Input should be a valid integer, unable to parse string as an integer"
            };
            return Ok(Resp::json(
                422,
                json!({"detail": [{"type": t, "loc": ["path", "pid"], "msg": msg, "input": pid}]}),
            ));
        }
    };
    let mut lease = app.pool.acquire().await.map_err(|_| pool_timeout(app))?;
    let res = async {
        let c = lease.conn.as_mut().unwrap();
        c.client.batch_execute("SELECT pg_sleep(0.05)").await?;
        match id {
            PInt::Big => Ok(None),
            PInt::Fits(id) => {
                if c.one.is_none() {
                    c.one = Some(
                        c.client
                            .prepare("SELECT id::int8, name, price::text, category FROM products WHERE id = $1")
                            .await?,
                    );
                }
                let st = c.one.clone().unwrap();
                c.client.query_opt(&st, &[&id]).await
            }
        }
    }
    .await;
    let row = match res {
        Ok(r) => r,
        Err(e) => {
            lease.broken = true;
            log("ERROR", &format!("db error: {}", e));
            return Err(internal());
        }
    };
    drop(lease);
    let row = match row {
        Some(r) => r,
        None => return Ok(Resp::detail(404, "Not Found")),
    };
    let id: i64 = row.try_get(0).map_err(|_| internal())?;
    let name: Option<String> = row.try_get(1).map_err(|_| internal())?;
    let price: Option<String> = row.try_get(2).map_err(|_| internal())?;
    let cat: Option<String> = row.try_get(3).map_err(|_| internal())?;
    let price = price.and_then(|p| p.parse::<f64>().ok()).ok_or_else(internal)?;
    Ok(Resp::json(200, json!({"id": id, "name": name, "price": num(price), "category": cat})))
}

fn parse_body(body: &[u8]) -> Result<Value, Fail> {
    serde_json::from_slice::<Value>(body).map_err(|_| internal())
}

async fn add_to_cart(app: &Arc<App>, user: &str, body: &[u8]) -> HResult {
    let v = parse_body(body)?;
    let obj = v.as_object().ok_or_else(internal)?;
    let pid = obj.get("product_id").ok_or_else(internal)?;
    let field = pyrepr::py_str(pid);
    let dumped = serde_json::to_string(&v).map_err(|_| internal())?;
    let key = format!("cart:{}", user);
    let mut c = redis::cmd("HSET");
    c.arg(&key).arg(field).arg(dumped);
    app.rds.run::<i64>(c).await.map_err(redis_fail)?;
    let mut c = redis::cmd("EXPIRE");
    c.arg(&key).arg(3600);
    app.rds.run::<i64>(c).await.map_err(redis_fail)?;
    Ok(Resp::json(200, json!({"ok": true})))
}

async fn get_cart(app: &Arc<App>, user: &str) -> HResult {
    let mut c = redis::cmd("HGETALL");
    c.arg(format!("cart:{}", user));
    let items: Vec<(String, String)> = app.rds.run(c).await.map_err(redis_fail)?;
    let mut m = Map::new();
    for (k, v) in items {
        let val = serde_json::from_str::<Value>(&v).map_err(|_| internal())?;
        m.insert(k, val);
    }
    Ok(Resp::json(200, Value::Object(m)))
}

async fn create_order(app: &Arc<App>, body: &[u8]) -> HResult {
    let v = parse_body(body)?;
    let obj = v.as_object().ok_or_else(internal)?;
    let user_id = obj.get("user_id").ok_or_else(internal)?.clone();
    let items = obj.get("items").ok_or_else(internal)?.clone();
    let id = uuid::Uuid::new_v4().to_string();
    let mut order = Map::new();
    order.insert("id".into(), Value::String(id.clone()));
    order.insert("user_id".into(), user_id);
    order.insert("items".into(), items);
    let dumped = serde_json::to_string(&Value::Object(order)).map_err(|_| internal())?;
    let mut c = redis::cmd("LPUSH");
    c.arg("orders").arg(dumped);
    app.rds.run::<i64>(c).await.map_err(redis_fail)?;
    Ok(Resp::json(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(app: &Arc<App>, oid: &str) -> HResult {
    let path = if app.receipts_dir.ends_with('/') {
        format!("{}{}.txt", app.receipts_dir, oid)
    } else {
        format!("{}/{}.txt", app.receipts_dir, oid)
    };
    if tokio::fs::metadata(&path).await.is_err() {
        return Ok(Resp::detail(404, "receipt not ready"));
    }
    let bytes = tokio::fs::read(&path).await.map_err(|_| internal())?;
    let s = String::from_utf8(bytes).map_err(|_| internal())?;
    // Python text mode: universal newlines.
    let s = s.replace("\r\n", "\n").replace('\r', "\n");
    Ok(Resp::text(200, "text/plain; charset=utf-8", s.into_bytes()))
}

async fn metrics(app: &Arc<App>) -> HResult {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for route in &m.order {
            let samples = &m.lat[route];
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let n = s.len() as i64;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = {
                    let i = (n as f64 * 0.95) as i64 - 1;
                    if i < 0 { i + n } else { i }
                };
                let r = |x: f64| num((x * 10.0).round() / 10.0);
                (r(s[(n / 2) as usize]), r(s[i95 as usize]))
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
    let q = async {
        let mut res = Vec::new();
        for k in ["orders", "orders:processing", "orders:failed"] {
            let mut c = redis::cmd("LLEN");
            c.arg(k);
            res.push(app.rds.run::<i64>(c).await?);
        }
        Ok::<_, redis::RedisError>(res)
    }
    .await;
    let queue = match q {
        Ok(r) => json!({"orders_pending": r[0], "orders_processing": r[1], "orders_failed": r[2]}),
        Err(e) => json!({"error": e.to_string()}),
    };
    out.insert("queue".into(), queue);
    Ok(Resp::json(200, Value::Object(out)))
}

// ---------------------------------------------------------------- dispatch
async fn handle(app: Arc<App>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().map(|s| s.to_string());
    let host = req
        .headers()
        .get(hyper::header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let seg = path.split('/').nth(1).unwrap_or("");
    let route_key = if seg.is_empty() { "root".to_string() } else { seg.to_string() };

    let needs_body = method == Method::POST;
    let body: Bytes = if needs_body {
        match req.into_body().collect().await {
            Ok(b) => b.to_bytes(),
            Err(_) => Bytes::new(),
        }
    } else {
        Bytes::new()
    };

    let routed = route(method.as_str(), &path);
    let result: HResult = match routed {
        Routed::Full(id, params) => match id {
            R::Openapi => Ok(Resp::text(200, "application/json", OPENAPI.as_bytes().to_vec())),
            R::Docs => Ok(Resp::text(200, "text/html; charset=utf-8", DOCS.as_bytes().to_vec())),
            R::Oauth => Ok(Resp::text(200, "text/html; charset=utf-8", OAUTH2.as_bytes().to_vec())),
            R::Redoc => Ok(Resp::text(200, "text/html; charset=utf-8", REDOC.as_bytes().to_vec())),
            R::Health => health(),
            R::Metrics => metrics(&app).await,
            R::Products => products(&app, query.as_deref()).await,
            R::Product => product(&app, &params[0]).await,
            R::CartPost => add_to_cart(&app, &params[0], &body).await,
            R::CartGet => get_cart(&app, &params[0]).await,
            R::OrdersPost => create_order(&app, &body).await,
            R::Receipt => receipt(&app, &params[0]).await,
        },
        Routed::Partial(allow) => {
            let mut r = Resp::detail(405, "Method Not Allowed");
            r.allow = Some(allow);
            Ok(r)
        }
        Routed::Redirect(alt) => {
            let mut loc = format!("http://{}{}", host, alt);
            if let Some(q) = &query {
                loc.push('?');
                loc.push_str(q);
            }
            Ok(Resp { status: 307, ctype: None, body: Vec::new(), allow: None, location: Some(loc) })
        }
        Routed::NotFound => Ok(Resp::detail(404, "Not Found")),
    };

    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (resp, raised) = match result {
        Ok(r) => (r, false),
        Err(Fail::Handled(r)) => (r, false),
        Err(Fail::Raised) => {
            log("ERROR", "unhandled error");
            (Resp::json(500, json!({"error": "internal error"})), true)
        }
    };
    {
        let mut m = app.metrics.lock().unwrap();
        if raised {
            *m.errors.entry(route_key.clone()).or_insert(0) += 1;
        } else {
            if !m.lat.contains_key(&route_key) {
                m.order.push(route_key.clone());
            }
            let d = m.lat.entry(route_key.clone()).or_default();
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(route_key.clone()).or_insert(0) += 1;
            if resp.status >= 500 {
                *m.errors.entry(route_key.clone()).or_insert(0) += 1;
            }
        }
    }
    log("INFO", &format!("{} {} {} {:.0}ms", method, path, resp.status, ms));

    let mut b = Response::builder().status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR));
    if let Some(c) = resp.ctype {
        b = b.header(CONTENT_TYPE, HeaderValue::from_static(c));
    }
    if let Some(a) = resp.allow {
        b = b.header(ALLOW, HeaderValue::from_static(a));
    }
    if let Some(l) = resp.location {
        if let Ok(h) = HeaderValue::from_str(&l) {
            b = b.header(LOCATION, h);
        }
    }
    Ok(b.body(Full::new(Bytes::from(resp.body))).unwrap())
}

#[tokio::main]
async fn main() {
    let db_host = std::env::var("DB_HOST").expect("DB_HOST");
    let db_name = std::env::var("DB_NAME").expect("DB_NAME");
    let db_user = std::env::var("DB_USER").expect("DB_USER");
    let db_password = std::env::var("DB_PASSWORD").expect("DB_PASSWORD");
    let redis_url = std::env::var("REDIS_URL").expect("REDIS_URL");
    let db_port: u16 = env_or("DB_PORT", "5432").parse().expect("DB_PORT");
    let pool_max: usize = env_or("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = env_or("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let receipts_dir = env_or("RECEIPTS_DIR", "/data/receipts");

    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&db_host).port(db_port).dbname(&db_name).user(&db_user).password(&db_password);
    cfg.connect_timeout(Duration::from_secs(2));

    let pool = Arc::new(Pool {
        cfg,
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(Vec::new()),
        timeout: Duration::from_secs_f64(pool_timeout),
        max: pool_max,
    });
    // psycopg_pool min_size=1: open one connection in the background.
    {
        let p = pool.clone();
        tokio::spawn(async move {
            match connect(&p.cfg).await {
                Ok(c) => p.idle.lock().unwrap().push(c),
                Err(e) => log("ERROR", &format!("db pool open failed: {}", e)),
            }
        });
    }
    let client = redis::Client::open(redis_url.as_str()).expect("REDIS_URL");
    let app = Arc::new(App {
        pool,
        rds: Rds { client, conn: tokio::sync::Mutex::new(None) },
        metrics: Mutex::new(Metrics::default()),
        receipts_dir,
    });
    log("INFO", &format!("api started pool_max={} db_host={}", pool_max, db_host));

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(x) => x,
            Err(_) => continue,
        };
        let app = app.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| handle(app.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
        });
    }
}
