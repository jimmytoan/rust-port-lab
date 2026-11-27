use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
    http::{header, StatusCode, Uri, Method},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use redis::{aio::ConnectionManager, AsyncCommands};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

fn log(level: &str, msg: &str) {
    eprintln!("{},{:03} {} api {}", chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
        chrono::Local::now().timestamp_subsec_millis(), level, msg);
}

#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct AppState {
    pool: Pool,
    rds: ConnectionManager,
    pool_timeout: Duration,
    pool_max: usize,
    receipts: String,
    m: Mutex<Metrics>,
}
type S = Arc<AppState>;

enum Err {
    PoolTimeout,
    Redis(redis::RedisError),
    Other(String),
    Http(StatusCode, &'static str),
}
impl From<redis::RedisError> for Err {
    fn from(e: redis::RedisError) -> Self { Err::Redis(e) }
}
impl From<tokio_postgres::Error> for Err {
    fn from(e: tokio_postgres::Error) -> Self { Err::Other(e.to_string()) }
}

fn jresp(code: StatusCode, v: Value) -> Response {
    (code, [(header::CONTENT_TYPE, "application/json")], v.to_string()).into_response()
}

impl Err {
    fn into_resp(self, st: &S) -> Response {
        match self {
            Err::PoolTimeout => {
                log("ERROR", &format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    st.pool_timeout.as_secs_f64(), st.pool_max));
                jresp(StatusCode::SERVICE_UNAVAILABLE, json!({"error": "database busy"}))
            }
            Err::Redis(e) => {
                if e.kind() == redis::ErrorKind::ResponseError || e.kind() == redis::ErrorKind::ExtensionError {
                    log("ERROR", &format!("redis error: {}", e));
                    jresp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "cache error"}))
                } else {
                    log("ERROR", &format!("unhandled error: {}", e));
                    jresp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "internal error"}))
                }
            }
            Err::Other(s) => {
                log("ERROR", &format!("unhandled error: {}", s));
                jresp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "internal error"}))
            }
            Err::Http(c, d) => jresp(c, json!({"detail": d})),
        }
    }
}

// Python json.dumps compatible (ensure_ascii, ", " and ": " separators)
fn pydump(v: &Value, out: &mut String) {
    match v {
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 { out.push_str(", "); }
                pydump(x, out);
            }
            out.push(']');
        }
        Value::Object(o) => {
            out.push('{');
            for (i, (k, x)) in o.iter().enumerate() {
                if i > 0 { out.push_str(", "); }
                pystr(k, out);
                out.push_str(": ");
                pydump(x, out);
            }
            out.push('}');
        }
        Value::String(s) => pystr(s, out),
        other => out.push_str(&other.to_string()),
    }
}
fn pystr(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut b = [0u16; 2];
                for u in c.encode_utf16(&mut b) {
                    out.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}
fn pyjson(v: &Value) -> String { let mut s = String::new(); pydump(v, &mut s); s }

async fn conn(st: &S) -> Result<deadpool_postgres::Object, Err> {
    let deadline = Instant::now() + st.pool_timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() { return Err(Err::PoolTimeout); }
        match tokio::time::timeout(left, st.pool.get()).await {
            Err(_) => return Err(Err::PoolTimeout),
            Ok(Ok(c)) => return Ok(c),
            Ok(Err(deadpool_postgres::PoolError::Timeout(_))) => return Err(Err::PoolTimeout),
            Ok(Err(_)) => tokio::time::sleep(Duration::from_millis(100).min(left)).await,
        }
    }
}

async fn health() -> Response { jresp(StatusCode::OK, json!({"status": "ok"})) }

async fn metrics(State(st): State<S>) -> Response {
    let mut out = serde_json::Map::new();
    {
        let m = st.m.lock().unwrap();
        for route in &m.order {
            let mut s: Vec<f64> = m.lat[route].iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| json!((x * 10.0).round() / 10.0);
            let idx = |i: i64| -> usize { if i < 0 { (s.len() as i64 + i) as usize } else { i as usize } };
            let (p50, p95) = if s.is_empty() { (Value::Null, Value::Null) } else {
                (r1(s[s.len() / 2]), r1(s[idx((s.len() as f64 * 0.95) as i64 - 1)]))
            };
            out.insert(route.clone(), json!({
                "count": m.count.get(route).copied().unwrap_or(0),
                "errors": m.errors.get(route).copied().unwrap_or(0),
                "p50_ms": p50, "p95_ms": p95}));
        }
    }
    let mut r = st.rds.clone();
    let q: Result<(i64, i64, i64), redis::RedisError> = async {
        Ok((r.llen("orders").await?, r.llen("orders:processing").await?, r.llen("orders:failed").await?))
    }.await;
    out.insert("queue".into(), match q {
        Ok((a, b, c)) => json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}),
        Err(e) => json!({"error": e.to_string()}),
    });
    jresp(StatusCode::OK, Value::Object(out))
}

fn urldecode(s: &str) -> String {
    let b = s.as_bytes();
    let mut o = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => { o.push(b' '); i += 1; }
            b'%' if i + 2 < b.len() + 0 && (b[i+1] as char).is_ascii_hexdigit() && (b[i+2] as char).is_ascii_hexdigit() => {
                o.push(u8::from_str_radix(&s[i+1..i+3], 16).unwrap()); i += 3;
            }
            c => { o.push(c); i += 1; }
        }
    }
    String::from_utf8_lossy(&o).into_owned()
}

async fn products(State(st): State<S>, RawQuery(q): RawQuery) -> Response {
    let mut category = "cat-1".to_string();
    if let Some(q) = q {
        for kv in q.split('&') {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            if urldecode(k) == "category" { category = urldecode(v); }
        }
    }
    let r: Result<Response, Err> = async {
        let c = conn(&st).await?;
        let rows = c.query(
            "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category]).await?;
        let v: Vec<Value> = rows.iter().map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, Option<f64>>(2)})).collect();
        Ok(jresp(StatusCode::OK, Value::Array(v)))
    }.await;
    r.unwrap_or_else(|e| e.into_resp(&st))
}

async fn product(State(st): State<S>, Path(pid): Path<String>) -> Response {
    let id: i64 = match pid.parse::<i64>() {
        Ok(i) if !pid.starts_with('+') || true => i,
        _ => {
            return jresp(StatusCode::UNPROCESSABLE_ENTITY, json!({"detail": [{"type": "int_parsing",
                "loc": ["path", "pid"], "msg": "Input should be a valid integer, unable to parse string as an integer",
                "input": pid}]}));
        }
    };
    let r: Result<Response, Err> = async {
        let c = conn(&st).await?;
        c.execute("SELECT pg_sleep(0.05)", &[]).await?;
        let row = c.query_opt("SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1",
            &[&id]).await;
        let row = match row {
            Ok(r) => r,
            Err(e) => return Err(e.into()),
        };
        match row {
            None => Err(Err::Http(StatusCode::NOT_FOUND, "Not Found")),
            Some(r) => Ok(jresp(StatusCode::OK, json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1),
                "price": r.get::<_, Option<f64>>(2), "category": r.get::<_, Option<String>>(3)}))),
        }
    }.await;
    r.unwrap_or_else(|e| e.into_resp(&st))
}

fn pystr_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Null => "None".into(),
        other => other.to_string(),
    }
}

async fn add_to_cart(State(st): State<S>, Path(user): Path<String>, body: Bytes) -> Response {
    let r: Result<Response, Err> = async {
        let b: Value = serde_json::from_slice(&body).map_err(|e| Err::Other(e.to_string()))?;
        let pid = b.as_object().and_then(|o| o.get("product_id")).ok_or_else(|| Err::Other("KeyError".into()))?;
        let mut r = st.rds.clone();
        let key = format!("cart:{}", user);
        let _: () = r.hset(&key, pystr_of(pid), pyjson(&b)).await?;
        let _: () = r.expire(&key, 3600).await?;
        Ok(jresp(StatusCode::OK, json!({"ok": true})))
    }.await;
    r.unwrap_or_else(|e| e.into_resp(&st))
}

async fn get_cart(State(st): State<S>, Path(user): Path<String>) -> Response {
    let r: Result<Response, Err> = async {
        let mut r = st.rds.clone();
        let h: Vec<(String, String)> = r.hgetall(format!("cart:{}", user)).await?;
        let mut m = serde_json::Map::new();
        for (k, v) in h {
            m.insert(k, serde_json::from_str(&v).map_err(|e| Err::Other(e.to_string()))?);
        }
        Ok(jresp(StatusCode::OK, Value::Object(m)))
    }.await;
    r.unwrap_or_else(|e| e.into_resp(&st))
}

async fn create_order(State(st): State<S>, body: Bytes) -> Response {
    let r: Result<Response, Err> = async {
        let b: Value = serde_json::from_slice(&body).map_err(|e| Err::Other(e.to_string()))?;
        let o = b.as_object().ok_or_else(|| Err::Other("TypeError".into()))?;
        let uid = o.get("user_id").ok_or_else(|| Err::Other("KeyError".into()))?;
        let items = o.get("items").ok_or_else(|| Err::Other("KeyError".into()))?;
        let id = uuid::Uuid::new_v4().to_string();
        let order = json!({"id": id, "user_id": uid, "items": items});
        let mut r = st.rds.clone();
        let _: () = r.lpush("orders", pyjson(&order)).await?;
        Ok(jresp(StatusCode::ACCEPTED, json!({"id": id, "status": "queued"})))
    }.await;
    r.unwrap_or_else(|e| e.into_resp(&st))
}

async fn receipt(State(st): State<S>, Path(oid): Path<String>) -> Response {
    let path = std::path::Path::new(&st.receipts).join(format!("{}.txt", oid));
    if !path.exists() {
        return jresp(StatusCode::NOT_FOUND, json!({"detail": "receipt not ready"}));
    }
    match tokio::fs::read(&path).await.ok().and_then(|b| String::from_utf8(b).ok()) {
        Some(s) => (StatusCode::OK, [(header::CONTENT_TYPE, "text/plain; charset=utf-8")], s.replace("\r\n", "\n")).into_response(),
        None => Err::Other("read failed".into()).into_resp(&st),
    }
}

async fn fallback(method: Method, uri: Uri) -> Response {
    let p = uri.path();
    let known = ["/health", "/metrics", "/products", "/orders"];
    let seg: Vec<&str> = p.trim_start_matches('/').split('/').collect();
    let exists = known.contains(&p)
        || (seg.len() == 2 && (seg[0] == "products" || seg[0] == "cart"))
        || (seg.len() == 3 && seg[0] == "orders" && seg[2] == "receipt");
    let _ = method;
    if exists { jresp(StatusCode::METHOD_NOT_ALLOWED, json!({"detail": "Method Not Allowed"})) }
    else { jresp(StatusCode::NOT_FOUND, json!({"detail": "Not Found"})) }
}

async fn mw(State(st): State<S>, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let route = req.uri().path().split('/').nth(1).map(|s| if s.is_empty() { "root" } else { s }).unwrap_or("root").to_string();
    let (method, path) = (req.method().clone(), req.uri().path().to_string());
    let start = Instant::now();
    let resp = next.run(req).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut m = st.m.lock().unwrap();
        if !m.lat.contains_key(&route) { m.order.push(route.clone()); }
        let l = m.lat.entry(route.clone()).or_default();
        if l.len() >= 500 { l.pop_front(); }
        l.push_back(ms);
        *m.count.entry(route.clone()).or_insert(0) += 1;
        if resp.status().as_u16() >= 500 { *m.errors.entry(route.clone()).or_insert(0) += 1; }
    }
    log("INFO", &format!("{} {} {} {:.0}ms", method, path, resp.status().as_u16(), ms));
    resp
}

fn env(k: &str) -> String { std::env::var(k).unwrap_or_else(|_| panic!("missing {}", k)) }
fn envd(k: &str, d: &str) -> String { std::env::var(k).unwrap_or_else(|_| d.to_string()) }

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST")).port(envd("DB_PORT", "5432").parse().unwrap()).dbname(&env("DB_NAME"))
        .user(&env("DB_USER")).password(env("DB_PASSWORD")).connect_timeout(Duration::from_secs(2));
    let pool_max: usize = envd("DB_POOL_MAX", "10").parse().unwrap();
    let pool_timeout = Duration::from_secs_f64(envd("DB_POOL_TIMEOUT", "3").parse().unwrap());
    let mgr = Manager::from_config(cfg, tokio_postgres::NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
    let pool = Pool::builder(mgr).max_size(pool_max).build().unwrap();
    let client = redis::Client::open(env("REDIS_URL")).expect("redis url");
    let rds = loop {
        match ConnectionManager::new(client.clone()).await {
            Ok(c) => break c,
            Err(e) => { log("ERROR", &format!("redis connect failed: {}", e)); tokio::time::sleep(Duration::from_secs(1)).await; }
        }
    };
    let st: S = Arc::new(AppState { pool, rds, pool_timeout, pool_max, receipts: envd("RECEIPTS_DIR", "/data/receipts"), m: Mutex::new(Metrics::default()) });
    log("INFO", &format!("api started pool_max={} db_host={}", pool_max, env("DB_HOST")));
    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/products", get(products))
        .route("/products/:pid", get(product))
        .route("/cart/:user", post(add_to_cart).get(get_cart))
        .route("/orders", post(create_order))
        .route("/orders/:oid/receipt", get(receipt))
        .fallback(fallback)
        .layer(axum::middleware::from_fn_with_state(st.clone(), mw))
        .with_state(st);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
