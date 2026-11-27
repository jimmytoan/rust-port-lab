use axum::{body::Body, http::{Request, Response, StatusCode, header}, Router};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct Pool {
    cfg: tokio_postgres::Config,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    sem: Arc<Semaphore>,
    timeout: Duration,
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
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}
impl Pool {
    async fn get(self: &Arc<Self>) -> Result<Conn, Fail> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::PoolTimeout),
        };
        loop {
            let cand = self.idle.lock().unwrap().pop();
            if let Some(c) = cand {
                if !c.is_closed() {
                    return Ok(Conn { client: Some(c), pool: self.clone(), _permit: permit });
                }
                continue;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Fail::PoolTimeout);
            }
            let r = tokio::time::timeout(deadline - now, self.cfg.connect(tokio_postgres::NoTls)).await;
            match r {
                Ok(Ok((client, connection))) => {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    return Ok(Conn { client: Some(client), pool: self.clone(), _permit: permit });
                }
                Ok(Err(_)) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(Fail::PoolTimeout);
                    }
                    tokio::time::sleep(Duration::from_millis(100).min(deadline - now)).await;
                }
                Err(_) => return Err(Fail::PoolTimeout),
            }
        }
    }
}

enum Fail {
    PoolTimeout,
    Cache,    // redis ResponseError
    Internal, // unhandled exception
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    pool: Arc<Pool>,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

fn jresp(status: u16, v: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}
fn detail(status: u16, msg: &str) -> Response<Body> {
    jresp(status, json!({ "detail": msg }))
}

fn classify(e: &redis::RedisError) -> Fail {
    if e.is_io_error() || e.is_connection_refusal() || e.is_connection_dropped() || e.is_timeout() {
        Fail::Internal
    } else {
        Fail::Cache
    }
}

impl State {
    async fn rcmd(&self, cmd: redis::Cmd) -> Result<redis::Value, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if g.is_none() {
            *g = Some(self.redis.get_multiplexed_async_connection().await?);
        }
        let mut c = g.clone().unwrap();
        drop(g);
        match cmd.query_async::<redis::Value>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => {
                if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() {
                    *self.rconn.lock().await = None;
                }
                Err(e)
            }
        }
    }
}

fn pyrepr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(a) => format!("[{}]", a.iter().map(pyrepr_q).collect::<Vec<_>>().join(", ")),
        Value::Object(o) => format!(
            "{{{}}}",
            o.iter().map(|(k, v)| format!("'{}': {}", k, pyrepr_q(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}
fn pyrepr_q(v: &Value) -> String {
    match v {
        Value::String(s) => format!("'{}'", s),
        _ => pyrepr(v),
    }
}

fn parse_int(s: &str) -> Option<i128> {
    let t = s.trim();
    if let Ok(i) = t.parse::<i128>() {
        return Some(i);
    }
    if t.contains(|c| c == '.' || c == 'e' || c == 'E') {
        if let Ok(f) = t.parse::<f64>() {
            if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e30 {
                return Some(f as i128);
            }
        }
    }
    None
}

fn redis_bulk_string(v: redis::Value) -> Option<String> {
    match v {
        redis::Value::BulkString(b) => String::from_utf8(b).ok(),
        redis::Value::SimpleString(s) => Some(s),
        _ => None,
    }
}

fn dec(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

#[derive(PartialEq, Clone, Copy)]
enum R { Health, Metrics, Products, Product, CartGet, CartPost, Orders, Receipt }

fn route_match(path: &str) -> Option<(Vec<&'static str>, Vec<String>, u8)> {
    // returns (allowed methods, params, route id)
    let segs: Vec<&str> = path.strip_prefix('/')?.split('/').collect();
    let ne = |s: &str| !s.is_empty();
    match segs.as_slice() {
        ["health"] => Some((vec!["GET"], vec![], 0)),
        ["metrics"] => Some((vec!["GET"], vec![], 1)),
        ["products"] => Some((vec!["GET"], vec![], 2)),
        ["products", p] if ne(p) => Some((vec!["GET"], vec![p.to_string()], 3)),
        ["cart", u] if ne(u) => Some((vec!["GET", "POST"], vec![u.to_string()], 4)),
        ["orders"] => Some((vec!["POST"], vec![], 6)),
        ["orders", o, "receipt"] if ne(o) => Some((vec!["GET"], vec![o.to_string()], 7)),
        _ => None,
    }
}

async fn handle(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let path = dec(&raw_path);
    let query = req.uri().query().unwrap_or("").to_string();
    let route = {
        let s = path.split('/').nth(1).unwrap_or("");
        if s.is_empty() { "root".to_string() } else { s.to_string() }
    };
    let body = axum::body::to_bytes(req.into_body(), usize::MAX).await.unwrap_or_default();
    let start = Instant::now();
    let res = dispatch(&st, &method, &path, &query, &raw_path, body.to_vec()).await;
    let resp = match res {
        Ok(r) => r,
        Err(Fail::PoolTimeout) => jresp(503, json!({"error": "database busy"})),
        Err(Fail::Cache) => jresp(500, json!({"error": "cache error"})),
        Err(Fail::Internal) => {
            let mut m = st.metrics.lock().unwrap();
            *m.errors.entry(route).or_insert(0) += 1;
            return jresp(500, json!({"error": "internal error"}));
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut m = st.metrics.lock().unwrap();
    let q = m.lat.entry(route.clone()).or_default();
    q.push_back(ms);
    if q.len() > 500 { q.pop_front(); }
    *m.count.entry(route.clone()).or_insert(0) += 1;
    if resp.status().as_u16() >= 500 {
        *m.errors.entry(route).or_insert(0) += 1;
    }
    resp
}

fn round1(x: f64) -> f64 { (x * 10.0).round() / 10.0 }

async fn dispatch(st: &Arc<State>, method: &str, path: &str, query: &str, raw_path: &str, body: Vec<u8>) -> Result<Response<Body>, Fail> {
    let (methods, params, id) = match route_match(path) {
        Some(m) => m,
        None => {
            if path.len() > 1 && path.ends_with('/') && route_match(&path[..path.len() - 1]).is_some() {
                let loc = if query.is_empty() { raw_path[..raw_path.len() - 1].to_string() } else { format!("{}?{}", &raw_path[..raw_path.len() - 1], query) };
                return Ok(Response::builder().status(307).header(header::LOCATION, loc).body(Body::empty()).unwrap());
            }
            return Ok(detail(404, "Not Found"));
        }
    };
    if !methods.contains(&method) {
        let mut r = detail(405, "Method Not Allowed");
        r.headers_mut().insert(header::ALLOW, methods.join(", ").parse().unwrap());
        return Ok(r);
    }
    match id {
        0 => Ok(jresp(200, json!({"status": "ok"}))),
        1 => {
            let mut out = Map::new();
            {
                let m = st.metrics.lock().unwrap();
                for (route, samples) in m.lat.iter() {
                    let mut s: Vec<f64> = samples.iter().cloned().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let (p50, p95) = if s.is_empty() { (Value::Null, Value::Null) } else {
                        let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                        let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                        (json!(round1(s[s.len() / 2])), json!(round1(s[i95])))
                    };
                    out.insert(route.clone(), json!({
                        "count": m.count.get(route).copied().unwrap_or(0),
                        "errors": m.errors.get(route).copied().unwrap_or(0),
                        "p50_ms": p50, "p95_ms": p95,
                    }));
                }
            }
            let mut q = Map::new();
            let mut err: Option<String> = None;
            for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
                let mut c = redis::cmd("LLEN");
                c.arg(key);
                match st.rcmd(c).await {
                    Ok(redis::Value::Int(n)) => { q.insert(k.into(), json!(n)); }
                    Ok(_) => { err = Some("unexpected".into()); break; }
                    Err(e) => { err = Some(e.to_string()); break; }
                }
            }
            out.insert("queue".into(), match err { Some(e) => json!({"error": e}), None => Value::Object(q) });
            Ok(jresp(200, Value::Object(out)))
        }
        2 => {
            let mut cat = "cat-1".to_string();
            for pair in query.split('&') {
                if pair.is_empty() { continue; }
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                if dec(&k.replace('+', " ")) == "category" {
                    cat = dec(&v.replace('+', " "));
                }
            }
            let conn = st.pool.get().await?;
            let rows = conn.client.as_ref().unwrap().query(
                "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1::text ORDER BY products.price LIMIT 20",
                &[&cat]).await.map_err(|_| Fail::Internal)?;
            let v: Vec<Value> = rows.iter().map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, Option<f64>>(2)})).collect();
            Ok(jresp(200, Value::Array(v)))
        }
        3 => {
            let raw = &params[0];
            let pid = match parse_int(raw) {
                Some(p) => p,
                None => return Ok(jresp(422, json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"], "msg": "Input should be a valid integer, unable to parse string as an integer", "input": raw}]}))),
            };
            let conn = st.pool.get().await?;
            let c = conn.client.as_ref().unwrap();
            c.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Fail::Internal)?;
            let row = match i64::try_from(pid) {
                Ok(p) => c.query_opt("SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8", &[&p]).await.map_err(|_| Fail::Internal)?,
                Err(_) => None,
            };
            match row {
                None => Ok(detail(404, "Not Found")),
                Some(r) => Ok(jresp(200, json!({"id": r.get::<_, i64>(0), "name": r.get::<_, Option<String>>(1), "price": r.get::<_, Option<f64>>(2), "category": r.get::<_, Option<String>>(3)}))),
            }
        }
        4 if method == "POST" => {
            let b: Value = serde_json::from_slice(&body).map_err(|_| Fail::Internal)?;
            let pidv = b.as_object().and_then(|o| o.get("product_id")).ok_or(Fail::Internal)?;
            let key = format!("cart:{}", params[0]);
            let mut c = redis::cmd("HSET");
            c.arg(&key).arg(pyrepr(pidv)).arg(b.to_string());
            st.rcmd(c).await.map_err(|e| classify(&e))?;
            let mut c = redis::cmd("EXPIRE");
            c.arg(&key).arg(3600);
            st.rcmd(c).await.map_err(|e| classify(&e))?;
            Ok(jresp(200, json!({"ok": true})))
        }
        4 => {
            let mut c = redis::cmd("HGETALL");
            c.arg(format!("cart:{}", params[0]));
            let v = st.rcmd(c).await.map_err(|e| classify(&e))?;
            let mut out = Map::new();
            if let redis::Value::Array(items) = v {
                let mut it = items.into_iter();
                while let (Some(k), Some(val)) = (it.next(), it.next()) {
                    let k = redis_bulk_string(k).ok_or(Fail::Internal)?;
                    let val = redis_bulk_string(val).ok_or(Fail::Internal)?;
                    out.insert(k, serde_json::from_str(&val).map_err(|_| Fail::Internal)?);
                }
            } else if let redis::Value::Map(items) = v {
                for (k, val) in items {
                    let k = redis_bulk_string(k).ok_or(Fail::Internal)?;
                    let val = redis_bulk_string(val).ok_or(Fail::Internal)?;
                    out.insert(k, serde_json::from_str(&val).map_err(|_| Fail::Internal)?);
                }
            }
            Ok(jresp(200, Value::Object(out)))
        }
        6 => {
            let b: Value = serde_json::from_slice(&body).map_err(|_| Fail::Internal)?;
            let o = b.as_object().ok_or(Fail::Internal)?;
            let uid = o.get("user_id").ok_or(Fail::Internal)?;
            let items = o.get("items").ok_or(Fail::Internal)?;
            let oid = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": oid, "user_id": uid, "items": items});
            let mut c = redis::cmd("LPUSH");
            c.arg("orders").arg(order.to_string());
            st.rcmd(c).await.map_err(|e| classify(&e))?;
            let mut r = jresp(202, json!({"id": oid, "status": "queued"}));
            *r.status_mut() = StatusCode::ACCEPTED;
            Ok(r)
        }
        _ => {
            let p = std::path::Path::new(&st.receipts).join(format!("{}.txt", params[0]));
            if params[0].contains('\0') || !p.exists() {
                return Ok(detail(404, "receipt not ready"));
            }
            let bytes = tokio::fs::read(&p).await.map_err(|_| Fail::Internal)?;
            let s = String::from_utf8(bytes).map_err(|_| Fail::Internal)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Response::builder().status(200).header(header::CONTENT_TYPE, "text/plain; charset=utf-8").body(Body::from(s)).unwrap())
        }
    }
}

#[tokio::main]
async fn main() {
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST", "db")).port(env("DB_PORT", "5432").parse().unwrap_or(5432))
        .dbname(&env("DB_NAME", "shop")).user(&env("DB_USER", "shop")).password(env("DB_PASSWORD", ""))
        .connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let to: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let pool = Arc::new(Pool { cfg, idle: Mutex::new(vec![]), sem: Arc::new(Semaphore::new(max)), timeout: Duration::from_secs_f64(to) });
    let st = Arc::new(State {
        pool,
        redis: redis::Client::open(env("REDIS_URL", "redis://cache:6379/0")).unwrap(),
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    let app = Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move { handle(st, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
