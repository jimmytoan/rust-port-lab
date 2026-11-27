use axum::{body::Bytes, http::{HeaderMap, Method, StatusCode, Uri}, response::Response, Router};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

struct Pool {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct St {
    pool: Pool,
    redis: redis::Client,
    receipts: String,
    m: Mutex<Metrics>,
}

enum Err {
    Busy,
    Cache,
    Internal,
    Http(u16, Value),
}

fn rerr(e: redis::RedisError) -> Err {
    if e.code().is_some() { Err::Cache } else { Err::Internal }
}

type R = Result<(u16, String, &'static str), Err>;
const JSON: &str = "application/json";

fn ok(v: Value) -> R { Ok((200, v.to_string(), JSON)) }

async fn pg_connect(cfg: &tokio_postgres::Config) -> Option<tokio_postgres::Client> {
    let r = tokio::time::timeout(Duration::from_secs(2), cfg.connect(tokio_postgres::NoTls)).await;
    match r {
        Ok(Ok((c, conn))) => {
            tokio::spawn(async move { let _ = conn.await; });
            Some(c)
        }
        _ => None,
    }
}

struct Conn<'a> {
    c: Option<tokio_postgres::Client>,
    _p: tokio::sync::OwnedSemaphorePermit,
    pool: &'a Pool,
}
impl Drop for Conn<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.c.take() {
            if !c.is_closed() { self.pool.idle.lock().unwrap().push(c); }
        }
    }
}

async fn get_conn(pool: &Pool) -> Result<Conn<'_>, Err> {
    let deadline = Instant::now() + pool.timeout;
    let permit = match tokio::time::timeout(pool.timeout, pool.sem.clone().acquire_owned()).await {
        Ok(Ok(p)) => p,
        _ => return Err(Err::Busy),
    };
    loop {
        let cand = pool.idle.lock().unwrap().pop();
        if let Some(c) = cand {
            if !c.is_closed() { return Ok(Conn { c: Some(c), _p: permit, pool }); }
            continue;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() { return Err(Err::Busy); }
        match tokio::time::timeout(left, pg_connect(&pool.cfg)).await {
            Ok(Some(c)) => return Ok(Conn { c: Some(c), _p: permit, pool }),
            Ok(None) => {
                let left = deadline.saturating_duration_since(Instant::now());
                tokio::time::sleep(left.min(Duration::from_millis(200))).await;
            }
            Err(_) => return Err(Err::Busy),
        }
    }
}

fn query_param(uri: &Uri, key: &str) -> Option<String> {
    let q = uri.query()?;
    let mut out = None;
    for kv in q.split('&') {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        if dec(k) == key { out = Some(dec(v)); }
    }
    out
}

fn dec(s: &str) -> String {
    let s = s.replace('+', " ");
    percent_encoding::percent_decode_str(&s).decode_utf8_lossy().into_owned()
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Null => "None".into(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

fn parse_body(b: &Bytes) -> Result<Map<String, Value>, Err> {
    match serde_json::from_slice::<Value>(b) {
        Ok(Value::Object(m)) => Ok(m),
        _ => Err(Err::Internal),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Route { Health, Metrics, Products, Product, CartGet, Orders, Receipt, None }

fn route(path: &str) -> (Route, Vec<String>, &'static str) {
    let segs: Vec<&str> = path.split('/').collect();
    if segs.len() < 2 || !segs[0].is_empty() { return (Route::None, vec![], ""); }
    let rest = &segs[1..];
    let ne = |s: &&str| !s.is_empty();
    match rest {
        ["health"] => (Route::Health, vec![], "GET, HEAD"),
        ["metrics"] => (Route::Metrics, vec![], "GET, HEAD"),
        ["products"] => (Route::Products, vec![], "GET, HEAD"),
        ["products", id] if ne(id) => (Route::Product, vec![dec(id)], "GET, HEAD"),
        ["cart", u] if ne(u) => (Route::CartGet, vec![dec(u)], "GET, HEAD, POST"),
        ["orders"] => (Route::Orders, vec![], "POST"),
        ["orders", id, "receipt"] if ne(id) => (Route::Receipt, vec![dec(id)], "GET, HEAD"),
        _ => (Route::None, vec![], ""),
    }
}

fn parse_int(s: &str) -> Option<i128> {
    let t = s.trim();
    let d = t.strip_prefix('+').or_else(|| t.strip_prefix('-')).unwrap_or(t);
    if d.is_empty() || !d.bytes().all(|c| c.is_ascii_digit()) || d.len() > 30 { return None; }
    t.parse::<i128>().ok()
}

async fn handle(st: &St, method: &Method, path: &str, uri: &Uri, body: Bytes) -> R {
    let (rt, args, allow) = route(path);
    if rt == Route::None {
        // trailing slash redirect
        let alt = if path.len() > 1 && path.ends_with('/') { path.trim_end_matches('/').to_string() } else { format!("{}/", path) };
        if route(&alt).0 != Route::None {
            return Err(Err::Http(307, json!(alt)));
        }
        return Err(Err::Http(404, json!({"detail": "Not Found"})));
    }
    let is_get = method == Method::GET || method == Method::HEAD;
    let is_post = method == Method::POST;
    let allowed = match rt {
        Route::CartGet => is_get || is_post,
        Route::Orders => is_post,
        _ => is_get,
    };
    if !allowed {
        return Err(Err::Http(405, json!({"detail": "Method Not Allowed", "allow": allow})));
    }
    match rt {
        Route::Health => ok(json!({"status": "ok"})),
        Route::Metrics => {
            let mut out = Map::new();
            {
                let m = st.m.lock().unwrap();
                for (route, samples) in &m.lat {
                    let mut s: Vec<f64> = samples.iter().cloned().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let r1 = |x: f64| (x * 10.0).round() / 10.0;
                    let (p50, p95) = if s.is_empty() { (Value::Null, Value::Null) } else {
                        let i95 = ((s.len() as f64 * 0.95) as i64 - 1).rem_euclid(s.len() as i64) as usize;
                        (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
                    };
                    out.insert(route.clone(), json!({
                        "count": m.count.get(route).copied().unwrap_or(0),
                        "errors": m.errors.get(route).copied().unwrap_or(0),
                        "p50_ms": p50, "p95_ms": p95}));
                }
            }
            let q = async {
                let mut c = st.redis.get_multiplexed_async_connection().await?;
                let a: i64 = redis::cmd("LLEN").arg("orders").query_async(&mut c).await?;
                let b: i64 = redis::cmd("LLEN").arg("orders:processing").query_async(&mut c).await?;
                let f: i64 = redis::cmd("LLEN").arg("orders:failed").query_async(&mut c).await?;
                Ok::<_, redis::RedisError>(json!({"orders_pending": a, "orders_processing": b, "orders_failed": f}))
            }.await;
            out.insert("queue".into(), q.unwrap_or_else(|e| json!({"error": e.to_string()})));
            ok(Value::Object(out))
        }
        Route::Products => {
            let cat = query_param(uri, "category").unwrap_or_else(|| "cat-1".into());
            let conn = get_conn(&st.pool).await?;
            let rows = conn.c.as_ref().unwrap().query(
                "SELECT id::int8, name::text, price::float8 AS p FROM products WHERE category = $1::text ORDER BY products.price LIMIT 20",
                &[&cat]).await.map_err(|_| Err::Internal)?;
            let v: Vec<Value> = rows.iter().map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, Option<f64>>(2)})).collect();
            ok(Value::Array(v))
        }
        Route::Product => {
            let raw = &args[0];
            let id = match parse_int(raw) {
                Some(i) => i,
                None => return Err(Err::Http(422, json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer", "input": raw}]}))),
            };
            let conn = get_conn(&st.pool).await?;
            let c = conn.c.as_ref().unwrap();
            c.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Err::Internal)?;
            let row = if id >= i64::MIN as i128 && id <= i64::MAX as i128 {
                c.query_opt("SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8", &[&(id as i64)])
                    .await.map_err(|_| Err::Internal)?
            } else { None };
            match row {
                None => Err(Err::Http(404, json!({"detail": "Not Found"}))),
                Some(r) => ok(json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1),
                    "price": r.get::<_, Option<f64>>(2), "category": r.get::<_, Option<String>>(3)})),
            }
        }
        Route::CartGet if is_post => {
            let b = parse_body(&body)?;
            let pid = b.get("product_id").ok_or(Err::Internal)?;
            let key = format!("cart:{}", args[0]);
            let val = Value::Object(b.clone()).to_string();
            let mut c = st.redis.get_multiplexed_async_connection().await.map_err(rerr)?;
            let _: i64 = redis::cmd("HSET").arg(&key).arg(py_str(pid)).arg(val).query_async(&mut c).await.map_err(rerr)?;
            let _: i64 = redis::cmd("EXPIRE").arg(&key).arg(3600).query_async(&mut c).await.map_err(rerr)?;
            ok(json!({"ok": true}))
        }
        Route::CartGet => {
            let key = format!("cart:{}", args[0]);
            let mut c = st.redis.get_multiplexed_async_connection().await.map_err(rerr)?;
            let h: Vec<(String, String)> = redis::cmd("HGETALL").arg(&key).query_async(&mut c).await.map_err(rerr)?;
            let mut out = Map::new();
            for (k, v) in h {
                out.insert(k, serde_json::from_str::<Value>(&v).map_err(|_| Err::Internal)?);
            }
            ok(Value::Object(out))
        }
        Route::Orders => {
            let b = parse_body(&body)?;
            let uid = b.get("user_id").ok_or(Err::Internal)?.clone();
            let items = b.get("items").ok_or(Err::Internal)?.clone();
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": id, "user_id": uid, "items": items});
            let mut c = st.redis.get_multiplexed_async_connection().await.map_err(rerr)?;
            let _: i64 = redis::cmd("LPUSH").arg("orders").arg(order.to_string()).query_async(&mut c).await.map_err(rerr)?;
            Ok((202, json!({"id": id, "status": "queued"}).to_string(), JSON))
        }
        Route::Receipt => {
            let p = format!("{}/{}.txt", st.receipts.trim_end_matches('/'), args[0]);
            let p = if st.receipts.is_empty() { p } else { p };
            if tokio::fs::metadata(&p).await.is_err() {
                return Err(Err::Http(404, json!({"detail": "receipt not ready"})));
            }
            let bytes = tokio::fs::read(&p).await.map_err(|_| Err::Internal)?;
            let s = String::from_utf8(bytes).map_err(|_| Err::Internal)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok((200, s, "text/plain; charset=utf-8"))
        }
        Route::None => unreachable!(),
    }
}

fn mk(status: u16, body: String, ct: Option<&str>, extra: Option<(&str, String)>) -> Response {
    let mut b = Response::builder().status(StatusCode::from_u16(status).unwrap());
    if let Some(ct) = ct { b = b.header("content-type", ct); }
    if let Some((k, v)) = extra { b = b.header(k, v); }
    b.body(axum::body::Body::from(body)).unwrap()
}

async fn app(st: Arc<St>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let path = uri.path().to_string();
    let rname = {
        let s = path.split('/').nth(1).unwrap_or("");
        if s.is_empty() { "root".to_string() } else { s.to_string() }
    };
    let start = Instant::now();
    let res = handle(&st, &method, &path, &uri, body).await;
    let (status, resp, counted) = match res {
        Ok((s, b, ct)) => (s, mk(s, b, Some(ct), None), true),
        Err(Err::Busy) => (503, mk(503, json!({"error": "database busy"}).to_string(), Some(JSON), None), true),
        Err(Err::Cache) => (500, mk(500, json!({"error": "cache error"}).to_string(), Some(JSON), None), true),
        Err(Err::Internal) => (500, mk(500, json!({"error": "internal error"}).to_string(), Some(JSON), None), false),
        Err(Err::Http(307, v)) => {
            let host = headers.get("host").and_then(|h| h.to_str().ok()).unwrap_or("localhost");
            let loc = format!("http://{}{}", host, v.as_str().unwrap_or("/"));
            let q = uri.query().map(|q| format!("?{}", q)).unwrap_or_default();
            (307, mk(307, String::new(), None, Some(("location", format!("{}{}", loc, q)))), true)
        }
        Err(Err::Http(405, v)) => {
            let allow = v["allow"].as_str().unwrap_or("").to_string();
            (405, mk(405, json!({"detail": "Method Not Allowed"}).to_string(), Some(JSON), Some(("allow", allow))), true)
        }
        Err(Err::Http(s, v)) => (s, mk(s, v.to_string(), Some(JSON), None), true),
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut m = st.m.lock().unwrap();
        if counted {
            let l = m.lat.entry(rname.clone()).or_default();
            if l.len() >= 500 { l.pop_front(); }
            l.push_back(ms);
            *m.count.entry(rname.clone()).or_insert(0) += 1;
            if status >= 500 { *m.errors.entry(rname).or_insert(0) += 1; }
        } else {
            *m.errors.entry(rname).or_insert(0) += 1;
        }
    }
    resp
}

fn env(k: &str, d: &str) -> String { std::env::var(k).unwrap_or_else(|_| d.to_string()) }

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST", "db")).port(env("DB_PORT", "5432").parse().unwrap_or(5432))
        .dbname(&env("DB_NAME", "")).user(&env("DB_USER", "")).password(env("DB_PASSWORD", ""))
        .connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let to: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let st = Arc::new(St {
        pool: Pool { cfg, sem: Arc::new(Semaphore::new(max)), idle: Mutex::new(vec![]), timeout: Duration::from_secs_f64(to) },
        redis: redis::Client::open(env("REDIS_URL", "redis://cache:6379/0")).expect("redis url"),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        m: Mutex::new(Metrics { lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });
    let router = Router::new().fallback(move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
        let st = st.clone();
        async move { app(st, method, uri, headers, body).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
