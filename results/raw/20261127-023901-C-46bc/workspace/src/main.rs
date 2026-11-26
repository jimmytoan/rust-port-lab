use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct Pool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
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
            self.pool.idle.lock().unwrap().insert(0, c);
        }
    }
}

impl Pool {
    async fn get(self: &Arc<Self>) -> Option<Conn> {
        let deadline = Instant::now() + self.timeout;
        let permit = tokio::time::timeout_at(deadline.into(), self.sem.clone().acquire_owned())
            .await
            .ok()?
            .ok()?;
        loop {
            let cand = {
                let mut g = self.idle.lock().unwrap();
                g.pop()
            };
            if let Some(c) = cand {
                return Some(Conn { client: Some(c), pool: self.clone(), _permit: permit });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let wait = remaining.min(Duration::from_secs(2));
            match tokio::time::timeout(wait, self.cfg.connect(tokio_postgres::NoTls)).await {
                Ok(Ok((client, connection))) => {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    return Some(Conn { client: Some(client), pool: self.clone(), _permit: permit });
                }
                _ => {
                    if Instant::now() >= deadline {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now()))).await;
                }
            }
        }
    }
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, i64>,
    errors: HashMap<String, i64>,
}

struct App {
    pool: Arc<Pool>,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

enum Out {
    Resp(Response),
    Unhandled,
}

fn jresp(status: u16, v: Value) -> Response {
    let mut r = Response::new(Body::from(serde_json::to_vec(&v).unwrap()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

fn internal() -> Out {
    Out::Resp(jresp(500, json!({"error": "internal error"})))
}

fn unhandled() -> Out {
    Out::Unhandled
}

fn py_repr_str(s: &str) -> String {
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
        Value::Number(n) => n.to_string(),
        Value::String(s) => py_repr_str(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, v)| format!("{}: {}", py_repr_str(k), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

/// pydantic lax str -> int
fn parse_int(s: &str) -> Option<i128> {
    let t = s.trim();
    if let Ok(v) = t.parse::<i128>() {
        return Some(v);
    }
    // "5.0" style
    if let Some((a, b)) = t.split_once('.') {
        if !b.is_empty() && b.bytes().all(|c| c == b'0') {
            return a.parse::<i128>().ok().filter(|_| !a.is_empty() && a != "+" && a != "-");
        }
    }
    None
}

fn is_redis_conn_err(e: &redis::RedisError) -> bool {
    e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout()
}

impl App {
    async fn rc(&self) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = self.redis.get_multiplexed_async_connection().await?;
        *g = Some(c.clone());
        Ok(c)
    }
    async fn reset(&self) {
        *self.rconn.lock().await = None;
    }
    /// map a redis error to a response
    async fn redis_err(&self, e: redis::RedisError) -> Out {
        if is_redis_conn_err(&e) {
            self.reset().await;
            internal_unhandled()
        } else {
            Out::Resp(jresp(500, json!({"error": "cache error"})))
        }
    }
}

fn internal_unhandled() -> Out {
    unhandled()
}

#[derive(Clone, Copy, PartialEq)]
enum R {
    Health,
    Metrics,
    Products,
    Product,
    CartGet,
    Orders,
    Receipt,
}

fn route(p: &str) -> Option<(R, Vec<String>, &'static [&'static str])> {
    const G: &[&str] = &["GET", "HEAD"];
    const GP: &[&str] = &["GET", "HEAD", "POST"];
    const P: &[&str] = &["POST"];
    let segs: Vec<&str> = p.split('/').collect();
    if segs.first() != Some(&"") {
        return None;
    }
    let s = &segs[1..];
    match s {
        ["health"] => Some((R::Health, vec![], G)),
        ["metrics"] => Some((R::Metrics, vec![], G)),
        ["products"] => Some((R::Products, vec![], G)),
        ["products", id] if !id.is_empty() => Some((R::Product, vec![id.to_string()], G)),
        ["cart", u] if !u.is_empty() => Some((R::CartGet, vec![u.to_string()], GP)),
        ["orders"] => Some((R::Orders, vec![], P)),
        ["orders", o, "receipt"] if !o.is_empty() => Some((R::Receipt, vec![o.to_string()], G)),
        _ => None,
    }
}

async fn dispatch(app: &Arc<App>, req: Request<Body>, path: &str, route_name: &str) -> Out {
    let _ = route_name;
    let method = req.method().as_str().to_string();
    let query = req.uri().query().map(|s| s.to_string());
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
        .to_string();
    let (r, params, allowed) = match route(path) {
        Some(x) => x,
        None => {
            // redirect_slashes
            if path.ends_with('/') {
                let np = &path[..path.len() - 1];
                if route(np).is_some() {
                    let mut loc = format!("http://{}{}", host, np);
                    if let Some(q) = &query {
                        loc.push('?');
                        loc.push_str(q);
                    }
                    let mut resp = Response::new(Body::empty());
                    *resp.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                    if let Ok(v) = HeaderValue::from_str(&loc) {
                        resp.headers_mut().insert(header::LOCATION, v);
                    }
                    return Out::Resp(resp);
                }
            }
            return Out::Resp(jresp(404, json!({"detail": "Not Found"})));
        }
    };
    let allowed: &[&str] = if r == R::CartGet { if allowed.contains(&method.as_str()) { allowed } else { &["POST"] } } else { allowed };
    if !allowed.contains(&method.as_str()) {
        let mut resp = jresp(405, json!({"detail": "Method Not Allowed"}));
        resp.headers_mut().insert(header::ALLOW, HeaderValue::from_str(&allowed.join(", ")).unwrap());
        return Out::Resp(resp);
    }
    let is_post = method == "POST";
    match r {
        R::Health => Out::Resp(jresp(200, json!({"status": "ok"}))),
        R::Metrics => metrics(app).await,
        R::Products => {
            let mut cat = "cat-1".to_string();
            if let Some(q) = &query {
                for (k, v) in form_urlencoded::parse(q.as_bytes()) {
                    if k == "category" {
                        cat = v.into_owned();
                    }
                }
            }
            products(app, &cat).await
        }
        R::Product => product(app, &params[0]).await,
        R::CartGet if is_post => {
            let body = match to_bytes(req.into_body(), usize::MAX).await {
                Ok(b) => b,
                Err(_) => return unhandled(),
            };
            add_to_cart(app, &params[0], &body).await
        }
        R::CartGet => get_cart(app, &params[0]).await,
        R::Orders => {
            let body = match to_bytes(req.into_body(), usize::MAX).await {
                Ok(b) => b,
                Err(_) => return unhandled(),
            };
            create_order(app, &body).await
        }
        R::Receipt => receipt(app, &params[0]).await,
    }
}

async fn metrics(app: &Arc<App>) -> Out {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i50 = s.len() / 2;
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                let r = |x: f64| json!((x * 10.0).round() / 10.0);
                (r(s[i50]), r(s[i95]))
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
    let q: redis::RedisResult<(i64, i64, i64)> = async {
        let mut c = app.rc().await?;
        let a: i64 = redis::cmd("LLEN").arg("orders").query_async(&mut c).await?;
        let b: i64 = redis::cmd("LLEN").arg("orders:processing").query_async(&mut c).await?;
        let d: i64 = redis::cmd("LLEN").arg("orders:failed").query_async(&mut c).await?;
        Ok((a, b, d))
    }
    .await;
    match q {
        Ok((a, b, c)) => {
            out.insert("queue".into(), json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}));
        }
        Err(e) => {
            if is_redis_conn_err(&e) {
                app.reset().await;
            }
            out.insert("queue".into(), json!({"error": e.to_string()}));
        }
    }
    Out::Resp(jresp(200, Value::Object(out)))
}

async fn products(app: &Arc<App>, cat: &str) -> Out {
    let mut conn = match app.pool.get().await {
        Some(c) => c,
        None => return Out::Resp(jresp(503, json!({"error": "database busy"}))),
    };
    let res = conn
        .client
        .as_ref()
        .unwrap()
        .query(
            "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await;
    let rows = match res {
        Ok(r) => r,
        Err(_) => {
            conn.client = None;
            return internal_unhandled();
        }
    };
    let v: Vec<Value> = rows
        .iter()
        .map(|r| {
            let id: i64 = r.get(0);
            let name: String = r.get(1);
            let price: f64 = r.get(2);
            json!({"id": id, "name": name, "price": price})
        })
        .collect();
    Out::Resp(jresp(200, Value::Array(v)))
}

async fn product(app: &Arc<App>, pid: &str) -> Out {
    let id = match parse_int(pid) {
        Some(i) => i,
        None => {
            return Out::Resp(jresp(
                422,
                json!({"detail": [{
                    "type": "int_parsing",
                    "loc": ["path", "pid"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer",
                    "input": pid
                }]}),
            ))
        }
    };
    let mut conn = match app.pool.get().await {
        Some(c) => c,
        None => return Out::Resp(jresp(503, json!({"error": "database busy"}))),
    };
    if conn.client.as_ref().unwrap().simple_query("SELECT pg_sleep(0.05)").await.is_err() {
        conn.client = None;
        return internal_unhandled();
    }
    let row = if id > i64::MAX as i128 || id < i64::MIN as i128 {
        None
    } else {
        let id = id as i64;
        let res = conn
            .client
            .as_ref()
            .unwrap()
            .query_opt(
                "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8",
                &[&id],
            )
            .await;
        match res {
            Ok(r) => r,
            Err(_) => {
                conn.client = None;
                return internal_unhandled();
            }
        }
    };
    drop(conn);
    match row {
        None => Out::Resp(jresp(404, json!({"detail": "Not Found"}))),
        Some(r) => {
            let id: i64 = r.get(0);
            let name: String = r.get(1);
            let price: f64 = r.get(2);
            let cat: String = r.get(3);
            Out::Resp(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
    }
}

async fn add_to_cart(app: &Arc<App>, user: &str, body: &[u8]) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return unhandled(),
    };
    let pid = match v.as_object().and_then(|o| o.get("product_id")) {
        Some(p) => py_str(p),
        None => return unhandled(),
    };
    let dumped = serde_json::to_string(&v).unwrap();
    let key = format!("cart:{}", user);
    let res: redis::RedisResult<()> = async {
        let mut c = app.rc().await?;
        let _: i64 = redis::cmd("HSET").arg(&key).arg(&pid).arg(&dumped).query_async(&mut c).await?;
        let _: i64 = redis::cmd("EXPIRE").arg(&key).arg(3600).query_async(&mut c).await?;
        Ok(())
    }
    .await;
    match res {
        Ok(()) => Out::Resp(jresp(200, json!({"ok": true}))),
        Err(e) => app.redis_err(e).await,
    }
}

async fn get_cart(app: &Arc<App>, user: &str) -> Out {
    let key = format!("cart:{}", user);
    let res: redis::RedisResult<Vec<(String, String)>> = async {
        let mut c = app.rc().await?;
        let r: Vec<(String, String)> = redis::cmd("HGETALL").arg(&key).query_async(&mut c).await?;
        Ok(r)
    }
    .await;
    match res {
        Ok(items) => {
            let mut m = Map::new();
            for (k, v) in items {
                match serde_json::from_str::<Value>(&v) {
                    Ok(j) => {
                        m.insert(k, j);
                    }
                    Err(_) => return unhandled(),
                }
            }
            Out::Resp(jresp(200, Value::Object(m)))
        }
        Err(e) => app.redis_err(e).await,
    }
}

async fn create_order(app: &Arc<App>, body: &[u8]) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return unhandled(),
    };
    let o = match v.as_object() {
        Some(o) => o,
        None => return unhandled(),
    };
    let (uid, items) = match (o.get("user_id"), o.get("items")) {
        (Some(a), Some(b)) => (a.clone(), b.clone()),
        _ => return unhandled(),
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": uid, "items": items});
    let dumped = serde_json::to_string(&order).unwrap();
    let res: redis::RedisResult<()> = async {
        let mut c = app.rc().await?;
        let _: i64 = redis::cmd("LPUSH").arg("orders").arg(&dumped).query_async(&mut c).await?;
        Ok(())
    }
    .await;
    match res {
        Ok(()) => Out::Resp(jresp(202, json!({"id": id, "status": "queued"}))),
        Err(e) => app.redis_err(e).await,
    }
}

async fn receipt(app: &Arc<App>, oid: &str) -> Out {
    let path = std::path::Path::new(&app.receipts).join(format!("{}.txt", oid));
    if oid.contains('\0') || tokio::fs::metadata(&path).await.is_err() {
        return Out::Resp(jresp(404, json!({"detail": "receipt not ready"})));
    }
    match tokio::fs::read(&path).await {
        Ok(b) => match String::from_utf8(b) {
            Ok(s) => {
                let s = s.replace("\r\n", "\n").replace('\r', "\n");
                let mut r = Response::new(Body::from(s));
                r.headers_mut()
                    .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
                Out::Resp(r)
            }
            Err(_) => unhandled(),
        },
        Err(_) => unhandled(),
    }
}

async fn handler(axum::extract::State(app): axum::extract::State<Arc<App>>, req: Request<Body>) -> Response {
    let raw = req.uri().path().to_string();
    let path = percent_decode_str(&raw).decode_utf8_lossy().into_owned();
    let route_name = path.split('/').nth(1).map(|s| s.to_string()).unwrap_or_default();
    let route_name = if route_name.is_empty() { "root".to_string() } else { route_name };
    let start = Instant::now();
    let out = dispatch(&app, req, &path, &route_name).await;
    match out {
        Out::Unhandled => {
            *app.metrics.lock().unwrap().errors.entry(route_name).or_insert(0) += 1;
            jresp(500, json!({"error": "internal error"}))
        }
        Out::Resp(r) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let mut m = app.metrics.lock().unwrap();
            let l = m.lat.entry(route_name.clone()).or_default();
            if l.len() >= 500 {
                l.pop_front();
            }
            l.push_back(ms);
            *m.count.entry(route_name.clone()).or_insert(0) += 1;
            if r.status().as_u16() >= 500 {
                *m.errors.entry(route_name).or_insert(0) += 1;
            }
            r
        }
    }
}

#[tokio::main]
async fn main() {
    let env = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k));
    let envd = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST"));
    cfg.port(envd("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&env("DB_NAME"));
    cfg.user(&env("DB_USER"));
    cfg.password(env("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let max: usize = envd("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let timeout: f64 = envd("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pool = Arc::new(Pool {
        sem: Arc::new(Semaphore::new(max)),
        idle: Mutex::new(vec![]),
        cfg,
        timeout: Duration::from_secs_f64(timeout),
    });
    {
        let p = pool.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((client, connection)) = p.cfg.connect(tokio_postgres::NoTls).await {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    p.idle.lock().unwrap().push(client);
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let redis = redis::Client::open(env("REDIS_URL")).expect("REDIS_URL");
    let app = Arc::new(App {
        pool,
        redis,
        rconn: tokio::sync::Mutex::new(None),
        receipts: envd("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    let router = Router::new().fallback(handler).with_state(app);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
