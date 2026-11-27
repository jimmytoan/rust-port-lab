use axum::body::Body;
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct Pool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
    timeout: Duration,
}

struct App {
    pool: Pool,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

enum Fail {
    PoolTimeout,
    CacheError,
    Internal,
}

type R = Result<Response, Fail>;

fn json_resp(status: u16, v: Value) -> Response {
    let mut r = Response::new(Body::from(v.to_string()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

fn detail(status: u16, msg: &str) -> Response {
    json_resp(status, json!({ "detail": msg }))
}

// ---------- pool ----------
impl Pool {
    async fn connect(&self) -> Result<tokio_postgres::Client, ()> {
        let r = tokio::time::timeout(Duration::from_secs(2), self.cfg.connect(tokio_postgres::NoTls)).await;
        match r {
            Ok(Ok((client, conn))) => {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                Ok(client)
            }
            _ => Err(()),
        }
    }

    async fn acquire(&self) -> Result<(tokio::sync::OwnedSemaphorePermit, tokio_postgres::Client), Fail> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::PoolTimeout),
        };
        loop {
            let c = self.idle.lock().unwrap().pop();
            if let Some(c) = c {
                return Ok((permit, c));
            }
            let remain = deadline.saturating_duration_since(Instant::now());
            if remain.is_zero() {
                return Err(Fail::PoolTimeout);
            }
            match tokio::time::timeout(remain, self.connect()).await {
                Ok(Ok(c)) => return Ok((permit, c)),
                _ => {
                    let remain = deadline.saturating_duration_since(Instant::now());
                    if remain.is_zero() {
                        return Err(Fail::PoolTimeout);
                    }
                    tokio::time::sleep(remain.min(Duration::from_millis(200))).await;
                }
            }
        }
    }

    fn release(&self, c: tokio_postgres::Client, ok: bool) {
        if ok && !c.is_closed() {
            self.idle.lock().unwrap().push(c);
        }
    }
}

// ---------- helpers ----------
fn pct_decode(s: &str, plus: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'%' && i + 2 < b.len() + 0 + 1 && i + 3 <= b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
            if let Some(v) = h {
                out.push(v);
                i += 3;
                continue;
            }
        }
        if plus && c == b'+' {
            out.push(b' ');
        } else {
            out.push(c);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_last(q: &str, key: &str) -> Option<String> {
    let mut res = None;
    for part in q.split(['&', ';']) {
        if part.is_empty() {
            continue;
        }
        let (k, v) = match part.split_once('=') {
            Some((k, v)) => (k, v),
            None => (part, ""),
        };
        if pct_decode(k, true) == key {
            res = Some(pct_decode(v, true));
        }
    }
    res
}

fn py_float_repr(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let e = format!("{:e}", f); // like -1.2345e-5
    let (mant, exp) = e.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let neg = mant.starts_with('-');
    let digits: String = mant.chars().filter(|c| c.is_ascii_digit()).collect();
    let sign = if neg { "-" } else { "" };
    if exp < -4 || exp >= 16 {
        let m = if digits.len() > 1 { format!("{}.{}", &digits[..1], &digits[1..]) } else { digits.clone() };
        format!("{}{}e{}{:02}", sign, m, if exp < 0 { "-" } else { "+" }, exp.abs())
    } else if exp < 0 {
        format!("{}0.{}{}", sign, "0".repeat((-exp - 1) as usize), digits)
    } else {
        let n = exp as usize + 1;
        if digits.len() <= n {
            format!("{}{}{}.0", sign, digits, "0".repeat(n - digits.len()))
        } else {
            format!("{}{}.{}", sign, &digits[..n], &digits[n..])
        }
    }
}

fn py_str_repr(s: &str) -> String {
    let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    let mut o = String::new();
    o.push(q);
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if c == q => {
                o.push('\\');
                o.push(c)
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => o.push_str(&format!("\\x{:02x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push(q);
    o
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else {
                py_float_repr(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(s) => py_str_repr(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, v)| format!("{}: {}", py_str_repr(k), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

/// pydantic lax int parsing of a path string.
enum PInt {
    Ok(i128),
    Bad,
}
fn parse_int(s: &str) -> PInt {
    let t = s.trim();
    let (neg, rest) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (ip, fp) = match rest.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    if ip.is_empty() || !ip.bytes().all(|c| c.is_ascii_digit()) {
        return PInt::Bad;
    }
    if let Some(f) = fp {
        if !f.bytes().all(|c| c == b'0') {
            return PInt::Bad;
        }
    }
    match ip.parse::<i128>() {
        Ok(v) => PInt::Ok(if neg { -v } else { v }),
        Err(_) => PInt::Ok(i128::MAX),
    }
}

// ---------- redis ----------
impl App {
    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, Fail> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        match self.redis.get_multiplexed_async_connection().await {
            Ok(c) => {
                *g = Some(c.clone());
                Ok(c)
            }
            Err(_) => Err(Fail::Internal),
        }
    }

    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, redis::RedisError> {
        let mut c = match self.rconn().await {
            Ok(c) => c,
            Err(_) => {
                return Err(redis::RedisError::from((redis::ErrorKind::Io, "connection failed")));
            }
        };
        let r = cmd.query_async::<T>(&mut c).await;
        if let Err(e) = &r {
            if e.code().is_none() {
                *self.rconn.lock().await = None;
            }
        }
        r
    }

    async fn rc<T: redis::FromRedisValue>(&self, mut cmd: redis::Cmd) -> Result<T, Fail> {
        self.rcmd::<T>(&mut cmd).await.map_err(|e| {
            if e.code().is_some() {
                eprintln!("redis error: {e}");
                Fail::CacheError
            } else {
                Fail::Internal
            }
        })
    }
}

fn json_body(body: &[u8]) -> Result<Value, Fail> {
    serde_json::from_slice::<Value>(body).map_err(|_| Fail::Internal)
}

// ---------- routes ----------
#[derive(Clone, Copy, PartialEq)]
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

const ROUTES: &[(Rt, &str, &str)] = &[
    (Rt::Health, "GET", "/health"),
    (Rt::Metrics, "GET", "/metrics"),
    (Rt::Products, "GET", "/products"),
    (Rt::Product, "GET", "/products/{}"),
    (Rt::CartPost, "POST", "/cart/{}"),
    (Rt::CartGet, "GET", "/cart/{}"),
    (Rt::OrdersPost, "POST", "/orders"),
    (Rt::Receipt, "GET", "/orders/{}/receipt"),
];

fn match_pat(pat: &str, path: &str) -> Option<Vec<String>> {
    let ps: Vec<&str> = pat.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut caps = vec![];
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            caps.push(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(caps)
}

/// returns (full match, first partial allow)
fn resolve(method: &str, path: &str) -> Option<Result<(Rt, Vec<String>), &'static str>> {
    let mut partial: Option<&'static str> = None;
    for (rt, m, pat) in ROUTES {
        if let Some(caps) = match_pat(pat, path) {
            if *m == method {
                return Some(Ok((*rt, caps)));
            }
            if partial.is_none() {
                partial = Some(m);
            }
        }
    }
    partial.map(Err)
}

async fn dispatch(app: &Arc<App>, req: Request<Body>) -> R {
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let path = pct_decode(&raw_path, false);
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let body = if method == Method::POST {
        match http_body_util::BodyExt::collect(req.into_body()).await {
            Ok(b) => b.to_bytes(),
            Err(_) => bytes::Bytes::new(),
        }
    } else {
        bytes::Bytes::new()
    };

    let res = resolve(method.as_str(), &path);
    let (rt, caps) = match res {
        Some(Ok(x)) => x,
        Some(Err(allow)) => {
            let mut r = detail(405, "Method Not Allowed");
            r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
            return Ok(r);
        }
        None => {
            if path != "/" {
                let alt = if let Some(p) = path.strip_suffix('/') { p.to_string() } else { format!("{path}/") };
                if resolve(method.as_str(), &alt).is_some() {
                    let mut loc = format!("http://{host}{alt}");
                    if !query.is_empty() {
                        loc.push('?');
                        loc.push_str(&query);
                    }
                    let mut r = Response::new(Body::empty());
                    *r.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                    if let Ok(v) = HeaderValue::from_str(&loc) {
                        r.headers_mut().insert(header::LOCATION, v);
                    }
                    return Ok(r);
                }
            }
            return Ok(detail(404, "Not Found"));
        }
    };

    match rt {
        Rt::Health => Ok(json_resp(200, json!({"status": "ok"}))),
        Rt::Metrics => Ok(metrics(app).await),
        Rt::Products => {
            let category = query_last(&query, "category").unwrap_or_else(|| "cat-1".to_string());
            let (permit, client) = app.pool.acquire().await?;
            let r = client
                .query(
                    "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&category],
                )
                .await;
            app.pool.release(client, r.is_ok());
            drop(permit);
            let rows = r.map_err(|e| {
                eprintln!("db error: {e}");
                Fail::Internal
            })?;
            let out: Vec<Value> = rows
                .iter()
                .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, Option<f64>>(2)}))
                .collect();
            Ok(json_resp(200, Value::Array(out)))
        }
        Rt::Product => {
            let raw = &caps[0];
            let pid = match parse_int(raw) {
                PInt::Ok(v) => v,
                PInt::Bad => {
                    return Ok(json_resp(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw}]}),
                    ))
                }
            };
            let (permit, client) = app.pool.acquire().await?;
            let r = async {
                client.execute("SELECT pg_sleep(0.05)", &[]).await?;
                if pid > i64::MAX as i128 || pid < i64::MIN as i128 {
                    return Ok(None);
                }
                let p = pid as i64;
                client
                    .query_opt(
                        "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8",
                        &[&p],
                    )
                    .await
            }
            .await;
            app.pool.release(client, r.is_ok());
            drop(permit);
            let row = r.map_err(|e| {
                eprintln!("db error: {e}");
                Fail::Internal
            })?;
            match row {
                None => Ok(detail(404, "Not Found")),
                Some(r) => Ok(json_resp(
                    200,
                    json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1),
                           "price": r.get::<_, Option<f64>>(2), "category": r.get::<_, Option<String>>(3)}),
                )),
            }
        }
        Rt::CartPost => {
            let user = &caps[0];
            let b = json_body(&body)?;
            let pidv = b.as_object().and_then(|m| m.get("product_id")).ok_or(Fail::Internal)?;
            let key = format!("cart:{user}");
            let field = py_str(pidv);
            let _: i64 = app
                .rc(redis::cmd("HSET").arg(&key).arg(&field).arg(b.to_string()).clone())
                .await?;
            let _: i64 = app.rc(redis::cmd("EXPIRE").arg(&key).arg(3600).clone()).await?;
            Ok(json_resp(200, json!({"ok": true})))
        }
        Rt::CartGet => {
            let key = format!("cart:{}", caps[0]);
            let m: HashMap<String, Vec<u8>> = app.rc(redis::cmd("HGETALL").arg(&key).clone()).await?;
            let mut out = Map::new();
            for (k, v) in m {
                let val: Value = serde_json::from_slice(&v).map_err(|_| Fail::Internal)?;
                out.insert(k, val);
            }
            Ok(json_resp(200, Value::Object(out)))
        }
        Rt::OrdersPost => {
            let b = json_body(&body)?;
            let m = b.as_object().ok_or(Fail::Internal)?;
            let uid = m.get("user_id").ok_or(Fail::Internal)?;
            let items = m.get("items").ok_or(Fail::Internal)?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": id, "user_id": uid, "items": items});
            let _: i64 = app.rc(redis::cmd("LPUSH").arg("orders").arg(order.to_string()).clone()).await?;
            Ok(json_resp(202, json!({"id": id, "status": "queued"})))
        }
        Rt::Receipt => {
            let path = format!("{}/{}.txt", app.receipts.trim_end_matches('/'), caps[0]);
            let p = std::path::Path::new(&path);
            if !p.exists() {
                return Ok(detail(404, "receipt not ready"));
            }
            let bytes = std::fs::read(p).map_err(|_| Fail::Internal)?;
            let s = String::from_utf8(bytes).map_err(|_| Fail::Internal)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            let mut r = Response::new(Body::from(s));
            r.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
            Ok(r)
        }
    }
}

async fn metrics(app: &Arc<App>) -> Response {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in &m.lat {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = ((s.len() as f64 * 0.95) as i64 - 1).rem_euclid(s.len() as i64) as usize;
                (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
            };
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0),
                       "errors": m.errors.get(route).copied().unwrap_or(0),
                       "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let q = async {
        let a: i64 = app.rcmd(&mut redis::cmd("LLEN").arg("orders").clone()).await.map_err(|e| e.to_string())?;
        let b: i64 = app.rcmd(&mut redis::cmd("LLEN").arg("orders:processing").clone()).await.map_err(|e| e.to_string())?;
        let c: i64 = app.rcmd(&mut redis::cmd("LLEN").arg("orders:failed").clone()).await.map_err(|e| e.to_string())?;
        Ok::<_, String>((a, b, c))
    }
    .await;
    out.insert(
        "queue".into(),
        match q {
            Ok((a, b, c)) => json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}),
            Err(e) => json!({ "error": e }),
        },
    );
    json_resp(200, Value::Object(out))
}

async fn handle(app: Arc<App>, req: Request<Body>) -> Response {
    let path = pct_decode(req.uri().path(), false);
    let route = {
        let seg = path.split('/').nth(1).unwrap_or("");
        if seg.is_empty() { "root".to_string() } else { seg.to_string() }
    };
    let start = Instant::now();
    let res = dispatch(&app, req).await;
    let (resp, raised) = match res {
        Ok(r) => (r, false),
        Err(Fail::PoolTimeout) => {
            eprintln!("PoolTimeout: couldn't get a connection");
            (json_resp(503, json!({"error": "database busy"})), false)
        }
        Err(Fail::CacheError) => (json_resp(500, json!({"error": "cache error"})), false),
        Err(Fail::Internal) => (json_resp(500, json!({"error": "internal error"})), true),
    };
    let mut m = app.metrics.lock().unwrap();
    if raised {
        *m.errors.entry(route).or_insert(0) += 1;
    } else {
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        let d = m.lat.entry(route.clone()).or_default();
        if d.len() >= 500 {
            d.pop_front();
        }
        d.push_back(ms);
        *m.count.entry(route.clone()).or_insert(0) += 1;
        if resp.status().as_u16() >= 500 {
            *m.errors.entry(route).or_insert(0) += 1;
        }
    }
    resp
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    let redis = redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("REDIS_URL");
    let app = Arc::new(App {
        pool: Pool {
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(vec![]),
            cfg,
            timeout: Duration::from_secs_f64(pool_timeout),
        },
        redis,
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics { lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });

    // min_size=1: warm one connection in the background
    let a2 = app.clone();
    tokio::spawn(async move {
        loop {
            if let Ok(c) = a2.pool.connect().await {
                a2.pool.idle.lock().unwrap().push(c);
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    let svc = axum::Router::new().fallback(move |req: Request<Body>| {
        let app = app.clone();
        async move { handle(app, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    eprintln!("api started");
    axum::serve(l, svc).await.unwrap();
}
