use axum::body::{Body, Bytes};
use axum::http::{header, HeaderValue, Method, Request, Response, StatusCode};
use axum::Router;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

// ---------------------------------------------------------------- pool
struct Pool {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct Conn {
    client: tokio_postgres::Client,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

enum DbErr {
    PoolTimeout,
    Other,
}

impl Pool {
    async fn get(&self) -> Result<Conn, DbErr> {
        let deadline = Instant::now() + self.timeout;
        let permit = match timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(DbErr::PoolTimeout),
        };
        loop {
            let c = self.idle.lock().unwrap().pop();
            if let Some(client) = c {
                return Ok(Conn { client, _permit: permit });
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(DbErr::PoolTimeout);
            }
            let rem = deadline - now;
            let to = rem.min(Duration::from_secs(2));
            match timeout(to, self.cfg.connect(tokio_postgres::NoTls)).await {
                Ok(Ok((client, connection))) => {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    return Ok(Conn { client, _permit: permit });
                }
                _ => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(DbErr::PoolTimeout);
                    }
                    sleep((deadline - now).min(Duration::from_millis(100))).await;
                }
            }
        }
    }
    fn put(&self, c: Conn) {
        self.idle.lock().unwrap().push(c.client);
    }
}

// ---------------------------------------------------------------- state
#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    pool: Pool,
    redis: redis::Client,
    rconn: Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts_dir: String,
    metrics: Mutex<Metrics>,
}

enum Out {
    Json(u16, Value),
    Text(u16, String),
    Redirect(String),
    Method405(&'static str),
    Unhandled,
}

fn internal() -> Out {
    Out::Unhandled
}
fn cache_error() -> Out {
    Out::Json(500, json!({"error": "cache error"}))
}
fn detail(code: u16, msg: &str) -> Out {
    Out::Json(code, json!({ "detail": msg }))
}

fn is_conn_err(e: &redis::RedisError) -> bool {
    e.is_io_error()
        || e.is_connection_dropped()
        || e.is_connection_refusal()
        || e.is_timeout()
        || matches!(e.kind(), redis::ErrorKind::ClientError)
}

impl State {
    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> Result<T, redis::RedisError> {
        let existing = self.rconn.lock().unwrap().clone();
        let mut conn = match existing {
            Some(c) => c,
            None => {
                let c = timeout(Duration::from_secs(10), self.redis.get_multiplexed_async_connection())
                    .await
                    .map_err(|_| redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout")))??;
                *self.rconn.lock().unwrap() = Some(c.clone());
                c
            }
        };
        let r: Result<T, _> = cmd.query_async(&mut conn).await;
        if let Err(e) = &r {
            if is_conn_err(e) {
                *self.rconn.lock().unwrap() = None;
            }
        }
        r
    }
}

fn redis_out(e: &redis::RedisError) -> Out {
    if is_conn_err(e) {
        internal()
    } else {
        cache_error()
    }
}

// ---------------------------------------------------------------- python-ish helpers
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
    let s = format!("{:e}", f.abs());
    let (mant, exp) = s.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let sign = if f < 0.0 { "-" } else { "" };
    if exp < -4 || exp >= 16 {
        let m = if digits.len() > 1 { format!("{}.{}", &digits[..1], &digits[1..]) } else { digits.clone() };
        let es = if exp < 0 { "-" } else { "+" };
        format!("{sign}{m}e{es}{:02}", exp.abs())
    } else if exp >= 0 {
        let e = exp as usize;
        if digits.len() > e + 1 {
            format!("{sign}{}.{}", &digits[..e + 1], &digits[e + 1..])
        } else {
            format!("{sign}{}{}.0", digits, "0".repeat(e + 1 - digits.len()))
        }
    } else {
        format!("{sign}0.{}{}", "0".repeat((-exp - 1) as usize), digits)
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

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        _ => py_repr(v),
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => {
            let s = n.to_string();
            if s.contains(['.', 'e', 'E']) {
                s.parse::<f64>().map(py_float_repr).unwrap_or(s)
            } else {
                s
            }
        }
        Value::String(s) => py_str_repr(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(o) => format!(
            "{{{}}}",
            o.iter().map(|(k, v)| format!("{}: {}", py_str_repr(k), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

enum PInt {
    Small(i64),
    Big,
    Bad,
}

fn parse_pyint(s: &str) -> PInt {
    let t = s.trim();
    let (neg, body) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let int_part = match body.split_once('.') {
        Some((i, f)) if !i.is_empty() && !f.is_empty() && f.bytes().all(|b| b == b'0') => i,
        Some(_) => return PInt::Bad,
        None => body,
    };
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return PInt::Bad;
    }
    match format!("{}{}", if neg { "-" } else { "" }, int_part).parse::<i64>() {
        Ok(n) => PInt::Small(n),
        Err(_) => PInt::Big,
    }
}

fn json_dumps_compat(v: &Value) -> String {
    serde_json::to_string(v).unwrap_or_default()
}

// ---------------------------------------------------------------- handlers
fn query_param(q: &str, name: &str) -> Option<String> {
    let mut found = None;
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().into_owned();
        if dec(k) == name {
            found = Some(dec(v));
        }
    }
    found
}

async fn h_metrics(st: &State) -> Out {
    let mut out = Map::new();
    {
        let m = st.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().copied().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let r1 = |x: f64| json!((x * 10.0).round() / 10.0);
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let idx = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                (r1(s[s.len() / 2]), r1(s[idx]))
            };
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0),
                       "errors": m.errors.get(route).copied().unwrap_or(0),
                       "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let mut q = Map::new();
    let mut err: Option<String> = None;
    for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match st.rcmd::<i64>(redis::cmd("LLEN").arg(key)).await {
            Ok(n) => {
                q.insert(k.into(), json!(n));
            }
            Err(e) => {
                err = Some(e.to_string());
                break;
            }
        }
    }
    out.insert("queue".into(), match err {
        Some(e) => json!({ "error": e }),
        None => Value::Object(q),
    });
    Out::Json(200, Value::Object(out))
}

async fn h_products(st: &State, query: &str) -> Out {
    let category = query_param(query, "category").unwrap_or_else(|| "cat-1".into());
    let conn = match st.pool.get().await {
        Ok(c) => c,
        Err(DbErr::PoolTimeout) => return Out::Json(503, json!({"error": "database busy"})),
        Err(DbErr::Other) => return internal(),
    };
    let r = conn
        .client
        .query(
            "SELECT id::bigint, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category],
        )
        .await;
    match r {
        Ok(rows) => {
            st.pool.put(conn);
            let arr: Vec<Value> = rows
                .iter()
                .map(|r| {
                    let id: i64 = r.get(0);
                    let name: String = r.get(1);
                    let price: f64 = r.get(2);
                    json!({"id": id, "name": name, "price": price})
                })
                .collect();
            Out::Json(200, Value::Array(arr))
        }
        Err(_) => internal(),
    }
}

async fn h_product(st: &State, pid: &str) -> Out {
    let n = match parse_pyint(pid) {
        PInt::Bad => {
            return Out::Json(
                422,
                json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer",
                    "input": pid}]}),
            )
        }
        PInt::Small(n) => Some(n),
        PInt::Big => None,
    };
    let conn = match st.pool.get().await {
        Ok(c) => c,
        Err(DbErr::PoolTimeout) => return Out::Json(503, json!({"error": "database busy"})),
        Err(DbErr::Other) => return internal(),
    };
    if conn.client.simple_query("SELECT pg_sleep(0.05)").await.is_err() {
        return internal();
    }
    let row = match n {
        None => None,
        Some(n) => {
            match conn
                .client
                .query_opt(
                    "SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1::bigint",
                    &[&n],
                )
                .await
            {
                Ok(r) => r,
                Err(_) => return internal(),
            }
        }
    };
    st.pool.put(conn);
    match row {
        None => detail(404, "Not Found"),
        Some(r) => {
            let id: i64 = r.get(0);
            let name: String = r.get(1);
            let price: f64 = r.get(2);
            let cat: String = r.get(3);
            Out::Json(200, json!({"id": id, "name": name, "price": price, "category": cat}))
        }
    }
}

async fn h_cart_post(st: &State, user: &str, body: &Bytes) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Out::Unhandled,
    };
    let pid = match v.as_object().and_then(|o| o.get("product_id")) {
        Some(p) => py_str(p),
        None => return Out::Unhandled,
    };
    let key = format!("cart:{user}");
    if let Err(e) = st.rcmd::<i64>(redis::cmd("HSET").arg(&key).arg(&pid).arg(json_dumps_compat(&v))).await {
        return redis_out(&e);
    }
    if let Err(e) = st.rcmd::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600)).await {
        return redis_out(&e);
    }
    Out::Json(200, json!({"ok": true}))
}

async fn h_cart_get(st: &State, user: &str) -> Out {
    let key = format!("cart:{user}");
    let r: Result<Vec<(String, String)>, _> = st.rcmd(redis::cmd("HGETALL").arg(&key)).await;
    match r {
        Err(e) => redis_out(&e),
        Ok(items) => {
            let mut m = Map::new();
            for (k, v) in items {
                match serde_json::from_str::<Value>(&v) {
                    Ok(j) => {
                        m.insert(k, j);
                    }
                    Err(_) => return Out::Unhandled,
                }
            }
            Out::Json(200, Value::Object(m))
        }
    }
}

async fn h_order(st: &State, body: &Bytes) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Out::Unhandled,
    };
    let o = match v.as_object() {
        Some(o) => o,
        None => return Out::Unhandled,
    };
    let (user, items) = match (o.get("user_id"), o.get("items")) {
        (Some(u), Some(i)) => (u.clone(), i.clone()),
        _ => return Out::Unhandled,
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": user, "items": items});
    if let Err(e) = st.rcmd::<i64>(redis::cmd("LPUSH").arg("orders").arg(json_dumps_compat(&order))).await {
        return redis_out(&e);
    }
    Out::Json(202, json!({"id": id, "status": "queued"}))
}

async fn h_receipt(st: &State, oid: &str) -> Out {
    let path = format!("{}/{}.txt", st.receipts_dir.trim_end_matches('/'), oid);
    let path = if st.receipts_dir.is_empty() { format!("{oid}.txt") } else { path };
    if oid.contains('\0') {
        return detail(404, "receipt not ready");
    }
    let p = std::path::PathBuf::from(&path);
    let exists = tokio::fs::metadata(&p).await.is_ok();
    if !exists {
        return detail(404, "receipt not ready");
    }
    let bytes = match tokio::fs::read(&p).await {
        Ok(b) => b,
        Err(_) => return Out::Unhandled,
    };
    match String::from_utf8(bytes) {
        Ok(s) => Out::Text(200, s.replace("\r\n", "\n").replace('\r', "\n")),
        Err(_) => Out::Unhandled,
    }
}

// ---------------------------------------------------------------- routing
fn allowed_for(segs: &[&str]) -> Option<&'static [&'static str]> {
    match segs {
        ["health"] | ["metrics"] | ["products"] => Some(&["GET"]),
        ["products", p] if !p.is_empty() => Some(&["GET"]),
        ["cart", u] if !u.is_empty() => Some(&["GET", "POST"]),
        ["orders"] => Some(&["POST"]),
        ["orders", o, "receipt"] if !o.is_empty() => Some(&["GET"]),
        _ => None,
    }
}

fn split(path: &str) -> Option<Vec<&str>> {
    path.strip_prefix('/').map(|r| r.split('/').collect())
}

fn full_match(path: &str, method: &str) -> bool {
    split(path)
        .and_then(|s| allowed_for(&s))
        .map(|a| a.contains(&method))
        .unwrap_or(false)
}

async fn dispatch(st: &State, method: &str, path: &str, query: &str, host: &str, body: &Bytes) -> Out {
    let segs = match split(path) {
        Some(s) => s,
        None => return detail(404, "Not Found"),
    };
    match allowed_for(&segs) {
        Some(allowed) if allowed.contains(&method) => match (segs.as_slice(), method) {
            (["health"], _) => Out::Json(200, json!({"status": "ok"})),
            (["metrics"], _) => h_metrics(st).await,
            (["products"], _) => h_products(st, query).await,
            (["products", p], _) => h_product(st, p).await,
            (["cart", u], "POST") => h_cart_post(st, u, body).await,
            (["cart", u], _) => h_cart_get(st, u).await,
            (["orders"], _) => h_order(st, body).await,
            (["orders", o, _], _) => h_receipt(st, o).await,
            _ => detail(404, "Not Found"),
        },
        Some(allowed) => Out::Method405(match allowed {
            ["GET"] => "GET",
            ["POST"] => "POST",
            _ => "POST",
        }),
        None => {
            if path != "/" {
                let alt = if let Some(s) = path.strip_suffix('/') { s.to_string() } else { format!("{path}/") };
                if full_match(&alt, method) {
                    let q = if query.is_empty() { String::new() } else { format!("?{query}") };
                    return Out::Redirect(format!("http://{host}{alt}{q}"));
                }
            }
            detail(404, "Not Found")
        }
    }
}

async fn handle(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let body = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(_) => Bytes::new(),
    };
    let path = percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let route = path.split('/').nth(1).map(|s| s.to_string()).unwrap_or_default();
    let route = if route.is_empty() { "root".to_string() } else { route };

    let start = Instant::now();
    let m: &Method = &method;
    let out = dispatch(&st, m.as_str(), &path, &query, &host, &body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;

    let status = match &out {
        Out::Json(c, _) | Out::Text(c, _) => *c,
        Out::Redirect(_) => 307,
        Out::Method405(_) => 405,
        Out::Unhandled => 500,
    };
    {
        let mut mm = st.metrics.lock().unwrap();
        if matches!(out, Out::Unhandled) {
            *mm.errors.entry(route.clone()).or_insert(0) += 1;
        } else {
            let dq = mm.lat.entry(route.clone()).or_default();
            if dq.len() >= 500 {
                dq.pop_front();
            }
            dq.push_back(ms);
            *mm.count.entry(route.clone()).or_insert(0) += 1;
            if status >= 500 {
                *mm.errors.entry(route.clone()).or_insert(0) += 1;
            }
        }
    }

    let mut b = Response::builder();
    let resp = match out {
        Out::Json(c, v) => b
            .status(StatusCode::from_u16(c).unwrap())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(v.to_string())),
        Out::Unhandled => b
            .status(500)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"error": "internal error"}).to_string())),
        Out::Text(c, s) => b
            .status(c)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(s)),
        Out::Redirect(l) => {
            b = b.status(307);
            if let Ok(h) = HeaderValue::from_str(&l) {
                b = b.header(header::LOCATION, h);
            }
            b.header(header::CONTENT_LENGTH, "0").body(Body::empty())
        }
        Out::Method405(a) => b
            .status(405)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ALLOW, a)
            .body(Body::from(json!({"detail": "Method Not Allowed"}).to_string())),
    };
    resp.unwrap_or_else(|_| Response::new(Body::empty()))
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("missing env {name}"))
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST"));
    cfg.port(std::env::var("DB_PORT").unwrap_or_else(|_| "5432".into()).parse().expect("DB_PORT"));
    cfg.dbname(&env("DB_NAME"));
    cfg.user(&env("DB_USER"));
    cfg.password(env("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = std::env::var("DB_POOL_MAX").unwrap_or_else(|_| "10".into()).parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = std::env::var("DB_POOL_TIMEOUT").unwrap_or_else(|_| "3".into()).parse().expect("DB_POOL_TIMEOUT");
    let st = Arc::new(State {
        pool: Pool {
            cfg,
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(Vec::new()),
            timeout: Duration::from_secs_f64(pool_timeout),
        },
        redis: redis::Client::open(env("REDIS_URL")).expect("REDIS_URL"),
        rconn: Mutex::new(None),
        receipts_dir: std::env::var("RECEIPTS_DIR").unwrap_or_else(|_| "/data/receipts".into()),
        metrics: Mutex::new(Metrics::default()),
    });
    // psycopg_pool keeps min_size=1 connection warm from startup.
    {
        let st = st.clone();
        tokio::spawn(async move {
            for _ in 0..100 {
                if let Ok(Ok((client, connection))) =
                    timeout(Duration::from_secs(2), st.pool.cfg.connect(tokio_postgres::NoTls)).await
                {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    st.pool.idle.lock().unwrap().push(client);
                    return;
                }
                sleep(Duration::from_millis(500)).await;
            }
        });
    }
    let app = Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move { handle(st, req).await }
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    axum::serve(listener, app).await.expect("serve");
}
