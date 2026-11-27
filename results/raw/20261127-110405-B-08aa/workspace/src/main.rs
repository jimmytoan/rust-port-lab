use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Router;
use redis::aio::MultiplexedConnection;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::{Client, NoTls};

enum Fail {
    Pool,
    Cache(String),
    Internal(String),
}

type Res = Result<Response, Fail>;

struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pg_cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<Client>>,
    pool_timeout: Duration,
    pool_max: usize,
    redis_client: redis::Client,
    rconn: tokio::sync::Mutex<Option<MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn jresp(status: u16, v: Value) -> Response {
    let mut r = Response::new(Body::from(v.to_string()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

// ---- python-style helpers
fn py_str_lit(s: &str) -> String {
    let j = serde_json::to_string(s).unwrap();
    let mut o = String::new();
    for c in j.chars() {
        if (c as u32) > 0x7e {
            let mut b = [0u16; 2];
            for u in c.encode_utf16(&mut b) {
                o.push_str(&format!("\\u{:04x}", u));
            }
        } else {
            o.push(c);
        }
    }
    o
}

fn dumps(v: &Value) -> String {
    match v {
        Value::String(s) => py_str_lit(s),
        Value::Array(a) => format!("[{}]", a.iter().map(dumps).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{}: {}", py_str_lit(k), dumps(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        o => o.to_string(),
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("'{}': {}", k, py_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        n => n.to_string(),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

fn parse_body(b: &Bytes) -> Result<Map<String, Value>, Fail> {
    match serde_json::from_slice::<Value>(b) {
        Ok(Value::Object(m)) => Ok(m),
        Ok(_) => Err(Fail::Internal("body is not an object".into())),
        Err(e) => Err(Fail::Internal(format!("bad json: {e}"))),
    }
}

// ---- postgres pool
struct Lease {
    _permit: OwnedSemaphorePermit,
    client: Client,
}

impl App {
    async fn acquire(&self) -> Result<Lease, Fail> {
        let deadline = Instant::now() + self.pool_timeout;
        let permit = match tokio::time::timeout(self.pool_timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::Pool),
        };
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok(Lease { _permit: permit, client: c });
        }
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Fail::Pool);
            }
            let attempt = tokio::time::timeout(remaining, self.pg_cfg.connect(NoTls)).await;
            if let Ok(Ok((client, conn))) = attempt {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                return Ok(Lease { _permit: permit, client });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(remaining.min(Duration::from_millis(200))).await;
        }
    }

    fn release(&self, l: Lease, ok: bool) {
        if ok && !l.client.is_closed() {
            self.idle.lock().unwrap().push(l.client);
        }
    }

    async fn redis(&self) -> Result<MultiplexedConnection, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = match tokio::time::timeout(
            Duration::from_secs(3),
            self.redis_client.get_multiplexed_async_connection(),
        )
        .await
        {
            Ok(r) => r?,
            Err(_) => {
                return Err(redis::RedisError::from(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "connect timeout",
                )))
            }
        };
        *g = Some(c.clone());
        Ok(c)
    }

    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, Fail> {
        let mut c = self.redis().await.map_err(|e| Fail::Internal(e.to_string()))?;
        match cmd.query_async::<T>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => {
                if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout() || e.code().is_none() {
                    *self.rconn.lock().await = None;
                    Err(Fail::Internal(e.to_string()))
                } else {
                    Err(Fail::Cache(e.to_string()))
                }
            }
        }
    }
}

fn parse_int(s: &str) -> Option<String> {
    // returns normalized decimal string
    let t = s.trim();
    let (neg, digits) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let d = digits.trim_start_matches('0');
    let d = if d.is_empty() { "0" } else { d };
    Some(if neg && d != "0" { format!("-{d}") } else { d.to_string() })
}

// ---- handlers
async fn products(app: &App, query: Option<&str>) -> Res {
    let mut category = "cat-1".to_string();
    if let Some(q) = query {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            if k == "category" {
                category = v.into_owned();
            }
        }
    }
    let lease = app.acquire().await?;
    let r = lease
        .client
        .query(
            "SELECT id::int8, name::text, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category],
        )
        .await;
    match r {
        Ok(rows) => {
            app.release(lease, true);
            let out: Vec<Value> = rows
                .iter()
                .map(|r| {
                    let id: i64 = r.get(0);
                    let name: Option<String> = r.get(1);
                    let price: Option<String> = r.get(2);
                    let price = price.and_then(|p| p.parse::<f64>().ok());
                    json!({"id": id, "name": name, "price": price})
                })
                .collect();
            Ok(jresp(200, Value::Array(out)))
        }
        Err(e) => {
            app.release(lease, false);
            Err(Fail::Internal(e.to_string()))
        }
    }
}

async fn product(app: &App, raw: &str) -> Res {
    let Some(norm) = parse_int(raw) else {
        return Ok(jresp(
            422,
            json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
            "msg":"Input should be a valid integer, unable to parse string as an integer","input":raw}]}),
        ));
    };
    let lease = app.acquire().await?;
    if let Err(e) = lease.client.simple_query("SELECT pg_sleep(0.05)").await {
        app.release(lease, false);
        return Err(Fail::Internal(e.to_string()));
    }
    let row = match norm.parse::<i64>() {
        Ok(id) => match lease
            .client
            .query_opt(
                "SELECT id::int8, name::text, price::text, category::text FROM products WHERE id = $1::int8",
                &[&id],
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                app.release(lease, false);
                return Err(Fail::Internal(e.to_string()));
            }
        },
        Err(_) => None,
    };
    app.release(lease, true);
    match row {
        None => Ok(jresp(404, json!({"detail": "Not Found"}))),
        Some(r) => {
            let id: i64 = r.get(0);
            let name: Option<String> = r.get(1);
            let price: Option<String> = r.get(2);
            let cat: Option<String> = r.get(3);
            let price = price.and_then(|p| p.parse::<f64>().ok());
            Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
    }
}

async fn add_to_cart(app: &App, user: &str, body: Bytes) -> Res {
    let m = parse_body(&body)?;
    let pid = m.get("product_id").ok_or_else(|| Fail::Internal("KeyError".into()))?;
    let key = format!("cart:{user}");
    let _: i64 = app
        .rcmd(redis::cmd("HSET").arg(&key).arg(py_str(pid)).arg(dumps(&Value::Object(m.clone()))).clone())
        .await?;
    let _: i64 = app.rcmd(redis::cmd("EXPIRE").arg(&key).arg(3600).clone()).await?;
    Ok(jresp(200, json!({"ok": true})))
}

async fn get_cart(app: &App, user: &str) -> Res {
    let h: Vec<(String, String)> = app.rcmd(redis::cmd("HGETALL").arg(format!("cart:{user}")).clone()).await?;
    let mut out = Map::new();
    for (k, v) in h {
        let pv: Value = serde_json::from_str(&v).map_err(|e| Fail::Internal(e.to_string()))?;
        out.insert(k, pv);
    }
    Ok(jresp(200, Value::Object(out)))
}

async fn create_order(app: &App, body: Bytes) -> Res {
    let m = parse_body(&body)?;
    let uid = m.get("user_id").ok_or_else(|| Fail::Internal("KeyError".into()))?;
    let items = m.get("items").ok_or_else(|| Fail::Internal("KeyError".into()))?;
    let id = uuid::Uuid::new_v4().to_string();
    let mut o = Map::new();
    o.insert("id".into(), json!(id));
    o.insert("user_id".into(), uid.clone());
    o.insert("items".into(), items.clone());
    let _: i64 = app.rcmd(redis::cmd("LPUSH").arg("orders").arg(dumps(&Value::Object(o))).clone()).await?;
    Ok(jresp(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(app: &App, oid: &str) -> Res {
    let path = format!("{}/{}.txt", app.receipts.trim_end_matches('/'), oid);
    if tokio::fs::metadata(&path).await.is_err() {
        return Ok(jresp(404, json!({"detail": "receipt not ready"})));
    }
    let bytes = tokio::fs::read(&path).await.map_err(|e| Fail::Internal(e.to_string()))?;
    let s = String::from_utf8(bytes).map_err(|e| Fail::Internal(e.to_string()))?;
    let s = s.replace("\r\n", "\n").replace('\r', "\n");
    let mut r = Response::new(Body::from(s));
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
    Ok(r)
}

async fn metrics(app: &App) -> Res {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = ((s.len() as f64 * 0.95) as isize) - 1;
                let i95 = if i95 < 0 { i95 + s.len() as isize } else { i95 } as usize;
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
    let mut q = Map::new();
    let mut err = None;
    for (name, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match app.rcmd::<i64>(redis::cmd("LLEN").arg(key).clone()).await {
            Ok(n) => {
                q.insert(name.into(), json!(n));
            }
            Err(Fail::Cache(e)) | Err(Fail::Internal(e)) => {
                err = Some(e);
                break;
            }
            Err(Fail::Pool) => {}
        }
    }
    out.insert(
        "queue".into(),
        match err {
            Some(e) => json!({"error": e}),
            None => Value::Object(q),
        },
    );
    Ok(jresp(200, Value::Object(out)))
}

enum R {
    Health,
    Metrics,
    Products,
    Product(String),
    CartGet(String),
    CartPost(String),
    Orders,
    Receipt(String),
}

fn matches(segs: &[&str], method: &str) -> Result<R, Option<&'static str>> {
    if segs.iter().any(|s| s.is_empty()) {
        return Err(None);
    }
    let ok = |allowed: &'static str, r: R| if allowed.split(", ").any(|m| m == method) { Ok(r) } else { Err(Some(allowed)) };
    match segs {
        ["health"] => ok("GET", R::Health),
        ["metrics"] => ok("GET", R::Metrics),
        ["products"] => ok("GET", R::Products),
        ["products", p] => ok("GET", R::Product(p.to_string())),
        ["cart", u] => {
            if method == "POST" {
                Ok(R::CartPost(u.to_string()))
            } else if method == "GET" {
                Ok(R::CartGet(u.to_string()))
            } else {
                Err(Some("POST"))
            }
        }
        ["orders"] => ok("POST", R::Orders),
        ["orders", o, "receipt"] => ok("GET", R::Receipt(o.to_string())),
        _ => Err(None),
    }
}

fn segs_of(path: &str) -> Vec<&str> {
    path.strip_prefix('/').unwrap_or(path).split('/').collect()
}

async fn dispatch(app: &App, req: Request) -> Res {
    let method = req.method().as_str().to_string();
    let uri = req.uri().clone();
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let dpath = percent_encoding::percent_decode_str(uri.path()).decode_utf8_lossy().into_owned();
    let r = matches(&segs_of(&dpath), &method);
    let route = match r {
        Ok(r) => r,
        Err(Some(allow)) => {
            let mut resp = jresp(405, json!({"detail": "Method Not Allowed"}));
            resp.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allow));
            return Ok(resp);
        }
        Err(None) => {
            if dpath.ends_with('/') && dpath.len() > 1 {
                let t = dpath.trim_end_matches('/');
                if matches(&segs_of(t), &method).is_ok() {
                    let mut loc = format!("http://{host}{}", uri.path().trim_end_matches('/'));
                    if let Some(q) = uri.query() {
                        loc.push('?');
                        loc.push_str(q);
                    }
                    let mut resp = Response::new(Body::empty());
                    *resp.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                    if let Ok(v) = HeaderValue::from_str(&loc) {
                        resp.headers_mut().insert(header::LOCATION, v);
                    }
                    return Ok(resp);
                }
            }
            return Ok(jresp(404, json!({"detail": "Not Found"})));
        }
    };
    let body = match route {
        R::CartPost(_) | R::Orders => axum::body::to_bytes(req.into_body(), usize::MAX)
            .await
            .map_err(|e| Fail::Internal(e.to_string()))?,
        _ => Bytes::new(),
    };
    match route {
        R::Health => Ok(jresp(200, json!({"status": "ok"}))),
        R::Metrics => metrics(app).await,
        R::Products => products(app, uri.query()).await,
        R::Product(p) => product(app, &p).await,
        R::CartGet(u) => get_cart(app, &u).await,
        R::CartPost(u) => add_to_cart(app, &u, body).await,
        R::Orders => create_order(app, body).await,
        R::Receipt(o) => receipt(app, &o).await,
    }
}

async fn handle(app: Arc<App>, req: Request) -> Response {
    let method = req.method().clone();
    let dpath = percent_encoding::percent_decode_str(req.uri().path()).decode_utf8_lossy().into_owned();
    let route = dpath.split('/').nth(1).map(|s| s.to_string()).unwrap_or_default();
    let route = if route.is_empty() { "root".to_string() } else { route };
    let start = Instant::now();
    let res = dispatch(&app, req).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (resp, normal) = match res {
        Ok(r) => (r, true),
        Err(Fail::Pool) => {
            eprintln!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", app.pool_timeout.as_secs_f64(), app.pool_max);
            (jresp(503, json!({"error": "database busy"})), true)
        }
        Err(Fail::Cache(e)) => {
            eprintln!("redis error: {e}");
            (jresp(500, json!({"error": "cache error"})), true)
        }
        Err(Fail::Internal(e)) => {
            eprintln!("unhandled error: {e}");
            (jresp(500, json!({"error": "internal error"})), false)
        }
    };
    {
        let mut m = app.metrics.lock().unwrap();
        if !normal {
            *m.errors.entry(route.clone()).or_insert(0) += 1;
        } else {
            let l = m.lat.entry(route.clone()).or_default();
            l.push_back(ms);
            if l.len() > 500 {
                l.pop_front();
            }
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if resp.status().as_u16() >= 500 {
                *m.errors.entry(route.clone()).or_insert(0) += 1;
            }
        }
    }
    println!("{} {} {} {:.0}ms", method, dpath, resp.status().as_u16(), ms);
    resp
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().unwrap());
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap();
    let pool_timeout = Duration::from_secs_f64(env("DB_POOL_TIMEOUT", "3").parse().unwrap());
    let app = Arc::new(App {
        pg_cfg: cfg,
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(Vec::new()),
        pool_timeout,
        pool_max,
        redis_client: redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("redis url"),
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics { lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });
    println!("api started pool_max={} db_host={}", pool_max, env("DB_HOST", ""));
    // pool min_size=1: keep one warm connection, like psycopg_pool
    {
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((client, conn)) = app.pg_cfg.connect(NoTls).await {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    app.idle.lock().unwrap().push(client);
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let router = Router::new()
        .fallback(move |req: Request| {
            let app = app.clone();
            async move { handle(app, req).await }
        })
        .layer(DefaultBodyLimit::disable());
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(listener, router).await.unwrap();
}
