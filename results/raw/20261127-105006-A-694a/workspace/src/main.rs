use axum::{body::Body, http::{Method, Request, StatusCode, header}, response::Response, Router};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use redis::AsyncCommands;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct St {
    pool: Pool,
    pool_timeout: Duration,
    pool_max: usize,
    rds: redis::aio::ConnectionManager,
    receipts: String,
    m: Mutex<Metrics>,
}

fn ts() -> String {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let secs = d.as_secs() as i64;
    let days = secs.div_euclid(86400);
    let r = secs.rem_euclid(86400);
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let dd = doy - (153 * mp + 2) / 5 + 1;
    let mm = if mp < 10 { mp + 3 } else { mp - 9 };
    if mm <= 2 { y += 1; }
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}", y, mm, dd, r / 3600, r % 3600 / 60, r % 60, d.subsec_millis())
}
fn log(level: &str, msg: &str) {
    eprintln!("{} {} api {}", ts(), level, msg);
}

// Python json.dumps formatting (", " / ": ", ensure_ascii)
struct PyFmt;
impl serde_json::ser::Formatter for PyFmt {
    fn begin_array_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_key<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        w.write_all(b": ")
    }
    fn write_string_fragment<W: ?Sized + std::io::Write>(&mut self, w: &mut W, s: &str) -> std::io::Result<()> {
        let mut buf = [0u16; 2];
        for c in s.chars() {
            if c.is_ascii() {
                w.write_all(&[c as u8])?;
            } else {
                for u in c.encode_utf16(&mut buf) {
                    write!(w, "\\u{:04x}", u)?;
                }
            }
        }
        Ok(())
    }
}
fn py_dumps(v: &Value) -> String {
    use serde::Serialize;
    let mut out = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut out, PyFmt);
    v.serialize(&mut ser).unwrap();
    String::from_utf8(out).unwrap()
}
fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Null => "None".into(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

enum Out {
    Json(u16, Value),
    Text(u16, String),
    DbBusy,
    CacheErr,
    Internal,
}
fn detail(code: u16, msg: &str) -> Out {
    Out::Json(code, json!({ "detail": msg }))
}
fn rerr(e: redis::RedisError) -> Out {
    if e.kind() == redis::ErrorKind::ResponseError {
        log("ERROR", &format!("redis error: {}", e));
        Out::CacheErr
    } else {
        log("ERROR", &format!("unhandled error: {}", e));
        Out::Internal
    }
}
fn internal<E: std::fmt::Display>(e: E) -> Out {
    log("ERROR", &format!("unhandled error: {}", e));
    Out::Internal
}

async fn get_conn(st: &St) -> Result<deadpool_postgres::Object, Out> {
    let deadline = Instant::now() + st.pool_timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, st.pool.get()).await {
            Ok(Ok(c)) => return Ok(c),
            Ok(Err(deadpool_postgres::PoolError::Backend(_))) => {
                if Instant::now() >= deadline { break; }
                tokio::time::sleep(Duration::from_millis(100).min(left)).await;
            }
            Ok(Err(_)) | Err(_) => break,
        }
    }
    log("ERROR", &format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", st.pool_timeout.as_secs_f64(), st.pool_max));
    Err(Out::DbBusy)
}

fn query_param(q: Option<&str>, key: &str) -> Option<String> {
    let mut found = None;
    for pair in q.unwrap_or("").split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let dec = |s: &str| percent_encoding::percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().into_owned();
        if dec(k) == key { found = Some(dec(v)); }
    }
    found
}

async fn handle(st: &Arc<St>, method: &Method, path: &str, query: Option<&str>, body: &[u8]) -> Out {
    let segs: Vec<&str> = path.split('/').collect(); // leading ""
    let seg = |i: usize| segs.get(i).copied();
    let dec = |s: &str| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned();
    let n = segs.len();
    let allowed: Option<&str>;
    match (seg(1), n) {
        (Some("health"), 2) => { allowed = Some("GET"); if method == Method::GET { return Out::Json(200, json!({"status":"ok"})); } }
        (Some("metrics"), 2) => { allowed = Some("GET"); if method == Method::GET { return metrics(st).await; } }
        (Some("products"), 2) => { allowed = Some("GET"); if method == Method::GET { return products(st, query).await; } }
        (Some("products"), 3) => { allowed = Some("GET"); if method == Method::GET { return product(st, &dec(segs[2])).await; } }
        (Some("cart"), 3) if !segs[2].is_empty() => {
            allowed = Some("GET, POST");
            let user = dec(segs[2]);
            if method == Method::POST { return add_cart(st, &user, body).await; }
            if method == Method::GET { return get_cart(st, &user).await; }
        }
        (Some("orders"), 2) => { allowed = Some("POST"); if method == Method::POST { return create_order(st, body).await; } }
        (Some("orders"), 4) if segs[3] == "receipt" && !segs[2].is_empty() => {
            allowed = Some("GET");
            if method == Method::GET { return receipt(st, &dec(segs[2])).await; }
        }
        _ => { allowed = None; }
    }
    if allowed.is_some() {
        return Out::Json(405, json!({"detail":"Method Not Allowed"}));
    }
    detail(404, "Not Found")
}

async fn metrics(st: &Arc<St>) -> Out {
    let mut out = Map::new();
    {
        let m = st.m.lock().unwrap();
        for route in &m.order {
            let Some(samples) = m.lat.get(route) else { continue };
            let mut s: Vec<f64> = samples.iter().copied().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| json!((x * 10.0).round() / 10.0);
            let (p50, p95) = if s.is_empty() { (Value::Null, Value::Null) } else {
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                (r1(s[s.len() / 2]), r1(s[i95]))
            };
            out.insert(route.clone(), json!({
                "count": m.count.get(route).copied().unwrap_or(0),
                "errors": m.errors.get(route).copied().unwrap_or(0),
                "p50_ms": p50, "p95_ms": p95,
            }));
        }
    }
    let mut c = st.rds.clone();
    let q = async {
        let a: i64 = c.llen("orders").await?;
        let b: i64 = c.llen("orders:processing").await?;
        let d: i64 = c.llen("orders:failed").await?;
        Ok::<_, redis::RedisError>((a, b, d))
    }.await;
    out.insert("queue".into(), match q {
        Ok((a, b, d)) => json!({"orders_pending": a, "orders_processing": b, "orders_failed": d}),
        Err(e) => json!({"error": e.to_string()}),
    });
    Out::Json(200, Value::Object(out))
}

async fn products(st: &Arc<St>, query: Option<&str>) -> Out {
    let cat = query_param(query, "category").unwrap_or_else(|| "cat-1".into());
    let conn = match get_conn(st).await { Ok(c) => c, Err(e) => return e };
    match conn.query("SELECT id::bigint, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20", &[&cat]).await {
        Ok(rows) => Out::Json(200, Value::Array(rows.iter().map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, f64>(2)})).collect())),
        Err(e) => internal(e),
    }
}

async fn product(st: &Arc<St>, pid: &str) -> Out {
    let t = pid.trim();
    let id: i64 = match t.parse() {
        Ok(v) => v,
        Err(_) => return Out::Json(422, json!({"detail":[{"type":"int_parsing","loc":["path","pid"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]})),
    };
    let conn = match get_conn(st).await { Ok(c) => c, Err(e) => return e };
    if let Err(e) = conn.execute("SELECT pg_sleep(0.05)", &[]).await { return internal(e); }
    match conn.query_opt("SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1::bigint", &[&id]).await {
        Ok(Some(r)) => Out::Json(200, json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, Option<String>>(3)})),
        Ok(None) => detail(404, "Not Found"),
        Err(e) => internal(e),
    }
}

fn parse_obj(body: &[u8]) -> Result<Map<String, Value>, Out> {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(m)) => Ok(m),
        Ok(_) => Err(internal("body is not an object")),
        Err(e) => Err(internal(e)),
    }
}

async fn add_cart(st: &Arc<St>, user: &str, body: &[u8]) -> Out {
    let m = match parse_obj(body) { Ok(m) => m, Err(e) => return e };
    let Some(pid) = m.get("product_id") else { return internal("KeyError: 'product_id'") };
    let key = format!("cart:{}", user);
    let mut c = st.rds.clone();
    let dumped = py_dumps(&Value::Object(m.clone()));
    if let Err(e) = c.hset::<_, _, _, ()>(&key, py_str(pid), dumped).await { return rerr(e); }
    if let Err(e) = c.expire::<_, ()>(&key, 3600).await { return rerr(e); }
    Out::Json(200, json!({"ok": true}))
}

async fn get_cart(st: &Arc<St>, user: &str) -> Out {
    let mut c = st.rds.clone();
    let h: Vec<(String, String)> = match c.hgetall(format!("cart:{}", user)).await { Ok(h) => h, Err(e) => return rerr(e) };
    let mut out = Map::new();
    for (k, v) in h {
        match serde_json::from_str::<Value>(&v) { Ok(v) => { out.insert(k, v); } Err(e) => return internal(e) }
    }
    Out::Json(200, Value::Object(out))
}

async fn create_order(st: &Arc<St>, body: &[u8]) -> Out {
    let m = match parse_obj(body) { Ok(m) => m, Err(e) => return e };
    let (Some(u), Some(items)) = (m.get("user_id"), m.get("items")) else { return internal("KeyError") };
    let id = uuid::Uuid::new_v4().to_string();
    let mut o = Map::new();
    o.insert("id".into(), json!(id));
    o.insert("user_id".into(), u.clone());
    o.insert("items".into(), items.clone());
    let mut c = st.rds.clone();
    if let Err(e) = c.lpush::<_, _, ()>("orders", py_dumps(&Value::Object(o))).await { return rerr(e); }
    Out::Json(202, json!({"id": id, "status": "queued"}))
}

async fn receipt(st: &Arc<St>, oid: &str) -> Out {
    let path = if oid.starts_with('/') { format!("{}.txt", oid) } else { format!("{}/{}.txt", st.receipts.trim_end_matches('/'), oid) };
    if !std::path::Path::new(&path).exists() { return detail(404, "receipt not ready"); }
    match tokio::fs::read(&path).await {
        Ok(b) => match String::from_utf8(b) {
            Ok(s) => Out::Text(200, s.replace("\r\n", "\n").replace('\r', "\n")),
            Err(e) => internal(e),
        },
        Err(e) => internal(e),
    }
}

async fn dispatch(st: Arc<St>, req: Request<Body>) -> Response {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let route = { let s = path.split('/').nth(1).unwrap_or(""); if s.is_empty() { "root".to_string() } else { s.to_string() } };
    let start = Instant::now();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
    let out = handle(&st, &parts.method, &path, parts.uri.query(), &bytes).await;
    let (code, ctype, text, is_exc) = match out {
        Out::Json(c, v) => (c, "application/json", serde_json::to_string(&v).unwrap(), false),
        Out::Text(c, s) => (c, "text/plain; charset=utf-8", s, false),
        Out::DbBusy => (503, "application/json", json!({"error":"database busy"}).to_string(), false),
        Out::CacheErr => (500, "application/json", json!({"error":"cache error"}).to_string(), false),
        Out::Internal => (500, "application/json", json!({"error":"internal error"}).to_string(), true),
    };
    {
        let mut m = st.m.lock().unwrap();
        if !m.order.contains(&route) && !is_exc { m.order.push(route.clone()); }
        if is_exc {
            *m.errors.entry(route.clone()).or_insert(0) += 1;
        } else {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let d = m.lat.entry(route.clone()).or_default();
            if d.len() >= 500 { d.pop_front(); }
            d.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if code >= 500 { *m.errors.entry(route.clone()).or_insert(0) += 1; }
            log("INFO", &format!("{} {} {} {:.0}ms", parts.method, path, code, ms));
        }
    }
    let mut r = Response::new(Body::from(text));
    *r.status_mut() = StatusCode::from_u16(code).unwrap();
    r.headers_mut().insert(header::CONTENT_TYPE, ctype.parse().unwrap());
    if code == 405 {
        let a = if path.starts_with("/cart") { "GET, POST" } else if path.starts_with("/orders") && path.len() <= 7 { "POST" } else { "GET" };
        r.headers_mut().insert(header::ALLOW, a.parse().unwrap());
    }
    r
}

fn env(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k))
}

#[tokio::main]
async fn main() {
    let pool_max: usize = std::env::var("DB_POOL_MAX").ok().and_then(|s| s.parse().ok()).unwrap_or(10);
    let pool_timeout: f64 = std::env::var("DB_POOL_TIMEOUT").ok().and_then(|s| s.parse().ok()).unwrap_or(3.0);
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST"));
    cfg.port(std::env::var("DB_PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(5432));
    cfg.dbname(&env("DB_NAME")).user(&env("DB_USER")).password(env("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let mgr = Manager::from_config(cfg, tokio_postgres::NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
    let pool = Pool::builder(mgr).max_size(pool_max).build().unwrap();
    let client = redis::Client::open(env("REDIS_URL")).expect("redis url");
    let rds = redis::aio::ConnectionManager::new(client).await.expect("redis connect");
    let st = Arc::new(St {
        pool, pool_timeout: Duration::from_secs_f64(pool_timeout), pool_max, rds,
        receipts: std::env::var("RECEIPTS_DIR").unwrap_or_else(|_| "/data/receipts".into()),
        m: Mutex::new(Metrics { order: vec![], lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });
    log("INFO", &format!("api started pool_max={} db_host={}", pool_max, env("DB_HOST")));
    let app = Router::new().fallback(move |req: Request<Body>| dispatch(st.clone(), req));
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
