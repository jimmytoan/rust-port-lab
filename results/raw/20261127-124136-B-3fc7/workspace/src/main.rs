use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderValue, Method, Request, Response, StatusCode},
    Router,
};
use percent_encoding::percent_decode_str;
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio_postgres::{Client, NoTls};

struct Resp {
    status: u16,
    ctype: &'static str,
    body: String,
    allow: Option<&'static str>,
    location: Option<String>,
    unhandled: bool,
}

fn jr(status: u16, v: Value) -> Resp {
    Resp { status, ctype: "application/json", body: v.to_string(), allow: None, location: None, unhandled: false }
}
fn internal() -> Resp {
    let mut r = jr(500, json!({"error": "internal error"}));
    r.unhandled = true;
    r
}
fn detail(status: u16, s: &str) -> Resp {
    jr(status, json!({ "detail": s }))
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<Client>>,
    dsn: String,
    pool_timeout: Duration,
    receipts: String,
    redis_url: String,
    metrics: Mutex<Metrics>,
}

type S = Arc<State>;

async fn pg_connect(dsn: &str) -> Result<Client, tokio_postgres::Error> {
    let (c, conn) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}

enum DbErr {
    Busy,
}

struct Conn {
    client: Option<Client>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    st: S,
}
impl Conn {
    fn release(mut self, ok: bool) {
        if ok {
            if let Some(c) = self.client.take() {
                self.st.idle.lock().unwrap().push(c);
            }
        }
    }
}

async fn get_conn(st: &S) -> Result<Conn, DbErr> {
    let deadline = Instant::now() + st.pool_timeout;
    let permit = match tokio::time::timeout(st.pool_timeout, st.sem.clone().acquire_owned()).await {
        Ok(Ok(p)) => p,
        Ok(Err(_)) => return Err(DbErr::Busy),
        Err(_) => return Err(DbErr::Busy),
    };
    let idle = st.idle.lock().unwrap().pop();
    if let Some(c) = idle {
        return Ok(Conn { client: Some(c), _permit: permit, st: st.clone() });
    }
    loop {
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
            return Err(DbErr::Busy);
        }
        match tokio::time::timeout(remain, pg_connect(&st.dsn)).await {
            Ok(Ok(c)) => return Ok(Conn { client: Some(c), _permit: permit, st: st.clone() }),
            Ok(Err(_)) => {
                let remain = deadline.saturating_duration_since(Instant::now());
                tokio::time::sleep(remain.min(Duration::from_millis(300))).await;
            }
            Err(_) => return Err(DbErr::Busy),
        }
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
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
        Value::String(s) => format!("'{}'", s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(o) => format!(
            "{{{}}}",
            o.iter().map(|(k, v)| format!("'{}': {}", k, py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}
fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

async fn redis_conn(st: &S) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
    let client = redis::Client::open(st.redis_url.as_str())?;
    tokio::time::timeout(Duration::from_secs(5), client.get_multiplexed_async_connection())
        .await
        .unwrap_or_else(|_| Err(redis::RedisError::from((redis::ErrorKind::IoError, "timeout"))))
}

fn redis_err(e: &redis::RedisError) -> Resp {
    if e.is_io_error() || e.is_connection_dropped() || e.is_timeout() || e.is_connection_refusal() {
        internal()
    } else {
        jr(500, json!({"error": "cache error"}))
    }
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    if let Ok(i) = t.parse::<i128>() {
        return Some(i);
    }
    if let Ok(f) = t.parse::<f64>() {
        if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e30 && !t.to_lowercase().contains("inf") && !t.to_lowercase().contains("nan") {
            return Some(f as i128);
        }
    }
    None
}

async fn handle_products(st: &S, query: &str) -> Resp {
    let mut category = "cat-1".to_string();
    for (k, v) in form_urlencoded::parse(query.as_bytes()) {
        if k == "category" {
            category = v.into_owned();
        }
    }
    let conn = match get_conn(st).await {
        Ok(c) => c,
        Err(_) => return busy(),
    };
    let r = conn
        .client
        .as_ref()
        .unwrap()
        .query(
            "SELECT id::bigint, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category],
        )
        .await;
    match r {
        Ok(rows) => {
            conn.release(true);
            let out: Vec<Value> = rows
                .iter()
                .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
                .collect();
            jr(200, Value::Array(out))
        }
        Err(_) => {
            conn.release(false);
            internal()
        }
    }
}

fn busy() -> Resp {
    jr(503, json!({"error": "database busy"}))
}

async fn handle_product(st: &S, raw: &str) -> Resp {
    let pid = match parse_pid(raw) {
        Some(p) => p,
        None => {
            return jr(
                422,
                json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer", "input": raw}]}),
            )
        }
    };
    let conn = match get_conn(st).await {
        Ok(c) => c,
        Err(_) => return busy(),
    };
    let cl = conn.client.as_ref().unwrap();
    if cl.simple_query("SELECT pg_sleep(0.05)").await.is_err() {
        conn.release(false);
        return internal();
    }
    let row = if pid >= i64::MIN as i128 && pid <= i64::MAX as i128 {
        match cl
            .query_opt("SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1", &[&(pid as i64)])
            .await
        {
            Ok(r) => r,
            Err(_) => {
                conn.release(false);
                return internal();
            }
        }
    } else {
        None
    };
    conn.release(true);
    match row {
        None => detail(404, "Not Found"),
        Some(r) => jr(
            200,
            json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
        ),
    }
}

async fn handle_cart_post(st: &S, user: &str, body: &[u8]) -> Resp {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return internal(),
    };
    let pid = match v.as_object().and_then(|o| o.get("product_id")) {
        Some(p) => py_str(p),
        None => return internal(),
    };
    let mut c = match redis_conn(st).await {
        Ok(c) => c,
        Err(e) => return redis_err(&e),
    };
    let key = format!("cart:{}", user);
    if let Err(e) = c.hset::<_, _, _, i64>(&key, pid, v.to_string()).await {
        return redis_err(&e);
    }
    if let Err(e) = c.expire::<_, i64>(&key, 3600).await {
        return redis_err(&e);
    }
    jr(200, json!({"ok": true}))
}

async fn handle_cart_get(st: &S, user: &str) -> Resp {
    let mut c = match redis_conn(st).await {
        Ok(c) => c,
        Err(e) => return redis_err(&e),
    };
    let m: HashMap<String, String> = match c.hgetall(format!("cart:{}", user)).await {
        Ok(m) => m,
        Err(e) => return redis_err(&e),
    };
    let mut out = serde_json::Map::new();
    for (k, v) in m {
        match serde_json::from_str::<Value>(&v) {
            Ok(j) => {
                out.insert(k, j);
            }
            Err(_) => return internal(),
        }
    }
    jr(200, Value::Object(out))
}

async fn handle_order(st: &S, body: &[u8]) -> Resp {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return internal(),
    };
    let o = match v.as_object() {
        Some(o) => o,
        None => return internal(),
    };
    let (u, items) = match (o.get("user_id"), o.get("items")) {
        (Some(u), Some(i)) => (u.clone(), i.clone()),
        _ => return internal(),
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": u, "items": items});
    let mut c = match redis_conn(st).await {
        Ok(c) => c,
        Err(e) => return redis_err(&e),
    };
    if let Err(e) = c.lpush::<_, _, i64>("orders", order.to_string()).await {
        return redis_err(&e);
    }
    jr(202, json!({"id": id, "status": "queued"}))
}

fn handle_receipt(st: &S, oid: &str) -> Resp {
    let path = std::path::Path::new(&st.receipts).join(format!("{}.txt", oid));
    if !path.exists() {
        return detail(404, "receipt not ready");
    }
    match std::fs::read(&path).ok().and_then(|b| String::from_utf8(b).ok()) {
        Some(s) => Resp { status: 200, ctype: "text/plain; charset=utf-8", body: s, allow: None, location: None, unhandled: false },
        None => internal(),
    }
}

async fn handle_metrics(st: &S) -> Resp {
    let mut out = serde_json::Map::new();
    {
        let m = st.metrics.lock().unwrap();
        for (route, samples) in &m.lat {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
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
                json!({"count": m.count.get(route).copied().unwrap_or(0), "errors": m.errors.get(route).copied().unwrap_or(0),
                       "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let q = async {
        let mut c = redis_conn(st).await?;
        let a: i64 = c.llen("orders").await?;
        let b: i64 = c.llen("orders:processing").await?;
        let f: i64 = c.llen("orders:failed").await?;
        Ok::<_, redis::RedisError>(json!({"orders_pending": a, "orders_processing": b, "orders_failed": f}))
    };
    match q.await {
        Ok(v) => {
            out.insert("queue".into(), v);
        }
        Err(e) => {
            out.insert("queue".into(), json!({"error": e.to_string()}));
        }
    }
    jr(200, Value::Object(out))
}

fn not_allowed(allow: &'static str) -> Resp {
    let mut r = detail(405, "Method Not Allowed");
    r.allow = Some(allow);
    r
}

async fn route(st: &S, method: &Method, path: &str, query: &str, body: &[u8], host: &str) -> Resp {
    let segs: Vec<&str> = path.split('/').collect(); // leading "" first
    let is_get = method == Method::GET;
    let is_post = method == Method::POST;
    // returns Some(resp) if path matches a route (with method check)
    let matched: Option<Option<u8>> = match (segs.len(), segs.get(1).copied()) {
        (2, Some("health")) => Some(if is_get { Some(0) } else { None }),
        (2, Some("metrics")) => Some(if is_get { Some(1) } else { None }),
        (2, Some("products")) => Some(if is_get { Some(2) } else { None }),
        (3, Some("products")) if !segs[2].is_empty() => Some(if is_get { Some(3) } else { None }),
        (3, Some("cart")) if !segs[2].is_empty() => Some(if is_get {
            Some(4)
        } else if is_post {
            Some(5)
        } else {
            None
        }),
        (2, Some("orders")) => Some(if is_post { Some(6) } else { None }),
        (4, Some("orders")) if !segs[2].is_empty() && segs[3] == "receipt" => Some(if is_get { Some(7) } else { None }),
        _ => None,
    };
    match matched {
        Some(Some(k)) => match k {
            0 => jr(200, json!({"status": "ok"})),
            1 => handle_metrics(st).await,
            2 => handle_products(st, query).await,
            3 => handle_product(st, segs[2]).await,
            4 => handle_cart_get(st, segs[2]).await,
            5 => handle_cart_post(st, segs[2], body).await,
            6 => handle_order(st, body).await,
            _ => handle_receipt(st, segs[2]),
        },
        Some(None) => not_allowed(match (segs.len(), segs[1]) {
            (3, "cart") => "POST",
            (2, "orders") => "POST",
            _ => "GET",
        }),
        None => {
            if path.len() > 1 && path.ends_with('/') {
                let stripped = path.trim_end_matches('/');
                let s2: Vec<&str> = stripped.split('/').collect();
                let exists = match (s2.len(), s2.get(1).copied()) {
                    (2, Some("health" | "metrics" | "products" | "orders")) => true,
                    (3, Some("products" | "cart")) => !s2[2].is_empty(),
                    (4, Some("orders")) => !s2[2].is_empty() && s2[3] == "receipt",
                    _ => false,
                };
                if exists {
                    let mut loc = format!("http://{}{}", host, stripped);
                    if !query.is_empty() {
                        loc.push('?');
                        loc.push_str(query);
                    }
                    return Resp { status: 307, ctype: "", body: String::new(), allow: None, location: Some(loc), unhandled: false };
                }
            }
            detail(404, "Not Found")
        }
    }
}

async fn handle(st: S, req: Request<Body>) -> Result<Response<Body>, std::convert::Infallible> {
    let (parts, body) = req.into_parts();
    let raw_path = parts.uri.path().to_string();
    let query = parts.uri.query().unwrap_or("").to_string();
    let host = parts.headers.get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost").to_string();
    let bytes = to_bytes(body, 64 * 1024 * 1024).await.unwrap_or_default();
    let path = percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let mroute = {
        let s = path.split('/').nth(1).unwrap_or("");
        if s.is_empty() { "root".to_string() } else { s.to_string() }
    };
    let start = Instant::now();
    let resp = route(&st, &parts.method, &path, &query, &bytes, &host).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut m = st.metrics.lock().unwrap();
        if resp.unhandled {
            *m.errors.entry(mroute).or_default() += 1;
        } else {
            let l = m.lat.entry(mroute.clone()).or_default();
            l.push_back(ms);
            if l.len() > 500 {
                l.pop_front();
            }
            *m.count.entry(mroute.clone()).or_default() += 1;
            if resp.status >= 500 {
                *m.errors.entry(mroute).or_default() += 1;
            }
        }
    }
    let mut b = Response::builder().status(StatusCode::from_u16(resp.status).unwrap());
    if !resp.ctype.is_empty() {
        b = b.header(header::CONTENT_TYPE, resp.ctype);
    }
    if let Some(a) = resp.allow {
        b = b.header(header::ALLOW, a);
    }
    if let Some(l) = resp.location {
        if let Ok(v) = HeaderValue::from_str(&l) {
            b = b.header(header::LOCATION, v);
        }
    }
    Ok(b.body(Body::from(resp.body)).unwrap())
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let dsn = format!(
        "host={} port={} dbname={} user={} password={} connect_timeout=2",
        env("DB_HOST", ""),
        env("DB_PORT", "5432"),
        env("DB_NAME", ""),
        env("DB_USER", ""),
        env("DB_PASSWORD", "")
    );
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let st: S = Arc::new(State {
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(vec![]),
        dsn: dsn.clone(),
        pool_timeout: Duration::from_secs_f64(pool_timeout),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        redis_url: env("REDIS_URL", "redis://cache:6379/0"),
        metrics: Mutex::new(Metrics::default()),
    });
    // warm one connection in the background, like the pool's min_size=1
    {
        let st = st.clone();
        tokio::spawn(async move {
            loop {
                match pg_connect(&st.dsn).await {
                    Ok(c) => {
                        st.idle.lock().unwrap().push(c);
                        break;
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                }
            }
        });
    }
    let st2 = st.clone();
    let app = Router::new().fallback(move |req: Request<Body>| handle(st2.clone(), req));
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
