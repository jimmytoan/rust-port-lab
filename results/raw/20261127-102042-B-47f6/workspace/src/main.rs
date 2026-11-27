use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderValue, Request, Response, StatusCode};
use axum::Router;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};
use tokio_postgres::{Client, NoTls};

// ---------- python-compatible json.dumps ----------
struct Py;
impl serde_json::ser::Formatter for Py {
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
                for u in c.encode_utf16(&mut buf).iter() {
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
    let mut ser = serde_json::Serializer::with_formatter(&mut out, Py);
    v.serialize(&mut ser).unwrap();
    String::from_utf8(out).unwrap()
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => n.to_string(),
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

// ---------- pool ----------
struct Pool {
    sem: Semaphore,
    idle: StdMutex<Vec<Client>>,
    dsn: String,
    timeout: Duration,
}
struct Conn<'a> {
    pool: &'a Pool,
    client: Option<Client>,
    _permit: tokio::sync::SemaphorePermit<'a>,
}
impl Drop for Conn<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if !c.is_closed() {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}
async fn pg_connect(dsn: &str) -> Result<Client, tokio_postgres::Error> {
    let (c, conn) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}
impl Pool {
    async fn acquire(&self) -> Option<Conn<'_>> {
        let deadline = Instant::now() + self.timeout;
        let permit = tokio::time::timeout(self.timeout, self.sem.acquire()).await.ok()?.ok()?;
        loop {
            let c = self.idle.lock().unwrap().pop();
            if let Some(c) = c {
                return Some(Conn { pool: self, client: Some(c), _permit: permit });
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            match tokio::time::timeout(left, pg_connect(&self.dsn)).await {
                Ok(Ok(c)) => return Some(Conn { pool: self, client: Some(c), _permit: permit }),
                _ => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    tokio::time::sleep(left.min(Duration::from_millis(100))).await;
                }
            }
        }
    }
}

// ---------- redis ----------
struct Rds {
    client: redis::Client,
    slot: Mutex<Option<redis::aio::MultiplexedConnection>>,
}
impl Rds {
    async fn conn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        let mut g = self.slot.lock().await;
        if let Some(c) = &*g {
            return Ok(c.clone());
        }
        let c = match tokio::time::timeout(Duration::from_secs(5), self.client.get_multiplexed_async_connection()).await {
            Ok(r) => r?,
            Err(_) => return Err(redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"))),
        };
        *g = Some(c.clone());
        Ok(c)
    }
    async fn run<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, E> {
        let mut c = self.conn().await.map_err(|e| self.classify(e))?;
        match cmd.query_async::<T>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => {
                let e2 = self.classify(e);
                if let E::Internal(_) = e2 {
                    *self.slot.lock().await = None;
                }
                Err(e2)
            }
        }
    }
    fn classify(&self, e: redis::RedisError) -> E {
        if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout() {
            E::Internal(e.to_string())
        } else {
            match e.kind() {
                redis::ErrorKind::ResponseError
                | redis::ErrorKind::TypeError
                | redis::ErrorKind::ExtensionError
                | redis::ErrorKind::ReadOnly
                | redis::ErrorKind::BusyLoadingError
                | redis::ErrorKind::ExecAbortError
                | redis::ErrorKind::NoScriptError
                | redis::ErrorKind::ClusterDown
                | redis::ErrorKind::MasterDown => E::Cache,
                _ => E::Internal(e.to_string()),
            }
        }
    }
}

// ---------- state ----------
enum E {
    Cache,
    Internal(String),
}
struct Out {
    status: u16,
    ctype: &'static str,
    body: Vec<u8>,
    allow: Option<&'static str>,
}
fn jout(status: u16, v: Value) -> Out {
    Out { status, ctype: "application/json", body: serde_json::to_vec(&v).unwrap(), allow: None }
}
impl From<tokio_postgres::Error> for E {
    fn from(e: tokio_postgres::Error) -> E {
        E::Internal(e.to_string())
    }
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}
struct St {
    pool: Pool,
    pool_max: usize,
    rds: Rds,
    receipts: String,
    metrics: StdMutex<Metrics>,
}

fn parse_pid(s: &str) -> Option<Option<i64>> {
    let t = s.trim();
    let d = t.strip_prefix('+').or_else(|| t.strip_prefix('-')).unwrap_or(t);
    if d.is_empty() || !d.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(t.parse::<i64>().ok())
}

fn query_param(q: &str, key: &str) -> Option<String> {
    let mut found = None;
    for part in q.split('&') {
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().into_owned();
        if dec(k) == key {
            found = Some(dec(v));
        }
    }
    found
}

async fn handle(st: Arc<St>, method: String, path: String, query: String, body: Vec<u8>) -> Result<Out, E> {
    let segs: Vec<&str> = path.split('/').collect(); // leading "" first
    let is_get = method == "GET" || method == "HEAD";
    let nf = || jout(404, json!({"detail": "Not Found"}));
    let na = |allow: &'static str| Out {
        allow: Some(allow),
        ..jout(405, json!({"detail": "Method Not Allowed"}))
    };
    if segs.len() < 2 || !segs[0].is_empty() {
        return Ok(nf());
    }
    match (segs.len(), segs[1]) {
        (2, "health") => {
            if !is_get {
                return Ok(na("GET, HEAD"));
            }
            Ok(jout(200, json!({"status": "ok"})))
        }
        (2, "metrics") => {
            if !is_get {
                return Ok(na("GET, HEAD"));
            }
            Ok(jout(200, metrics(&st).await))
        }
        (2, "products") => {
            if !is_get {
                return Ok(na("GET, HEAD"));
            }
            let cat = query_param(&query, "category").unwrap_or_else(|| "cat-1".into());
            let conn = match st.pool.acquire().await {
                Some(c) => c,
                None => return Ok(busy(&st)),
            };
            let rows = conn
                .client
                .as_ref()
                .unwrap()
                .query(
                    "SELECT id::int8, name, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&cat],
                )
                .await?;
            drop(conn);
            let mut arr = Vec::new();
            for r in rows {
                let id: i64 = r.get(0);
                let name: Option<String> = r.get(1);
                let price: String = r.get(2);
                let p: f64 = price.parse().map_err(|_| E::Internal("price".into()))?;
                arr.push(json!({"id": id, "name": name, "price": p}));
            }
            Ok(jout(200, Value::Array(arr)))
        }
        (3, "products") => {
            if !is_get {
                return Ok(na("GET, HEAD"));
            }
            let pid = match parse_pid(segs[2]) {
                Some(p) => p,
                None => {
                    return Ok(jout(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                        "msg": "Input should be a valid integer, unable to parse string as an integer",
                        "input": segs[2]}]}),
                    ))
                }
            };
            let conn = match st.pool.acquire().await {
                Some(c) => c,
                None => return Ok(busy(&st)),
            };
            let cl = conn.client.as_ref().unwrap();
            cl.batch_execute("SELECT pg_sleep(0.05)").await?;
            let row = match pid {
                Some(p) => {
                    cl.query_opt(
                        "SELECT id::int8, name, price::text, category FROM products WHERE id = $1::int8",
                        &[&p],
                    )
                    .await?
                }
                None => None,
            };
            drop(conn);
            match row {
                None => Ok(jout(404, json!({"detail": "Not Found"}))),
                Some(r) => {
                    let id: i64 = r.get(0);
                    let name: Option<String> = r.get(1);
                    let price: String = r.get(2);
                    let cat: Option<String> = r.get(3);
                    let p: f64 = price.parse().map_err(|_| E::Internal("price".into()))?;
                    Ok(jout(200, json!({"id": id, "name": name, "price": p, "category": cat})))
                }
            }
        }
        (3, "cart") => {
            let user = segs[2];
            let key = format!("cart:{}", user);
            if method == "POST" {
                let v: Value = serde_json::from_slice(&body).map_err(|e| E::Internal(e.to_string()))?;
                let pidv = v
                    .as_object()
                    .and_then(|o| o.get("product_id"))
                    .ok_or_else(|| E::Internal("bad body".into()))?;
                let field = py_str(pidv);
                let _: i64 = st.rds.run(redis::cmd("HSET").arg(&key).arg(&field).arg(py_dumps(&v)).to_owned()).await?;
                let _: i64 = st.rds.run(redis::cmd("EXPIRE").arg(&key).arg(3600).to_owned()).await?;
                Ok(jout(200, json!({"ok": true})))
            } else if is_get {
                let h: Vec<(String, String)> = st.rds.run(redis::cmd("HGETALL").arg(&key).to_owned()).await?;
                let mut m = Map::new();
                for (k, v) in h {
                    let pv: Value = serde_json::from_str(&v).map_err(|e| E::Internal(e.to_string()))?;
                    m.insert(k, pv);
                }
                Ok(jout(200, Value::Object(m)))
            } else {
                Ok(na("POST"))
            }
        }
        (2, "orders") => {
            if method != "POST" {
                return Ok(na("POST"));
            }
            let v: Value = serde_json::from_slice(&body).map_err(|e| E::Internal(e.to_string()))?;
            let o = v.as_object().ok_or_else(|| E::Internal("bad body".into()))?;
            let uid = o.get("user_id").ok_or_else(|| E::Internal("missing".into()))?;
            let items = o.get("items").ok_or_else(|| E::Internal("missing".into()))?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": id, "user_id": uid, "items": items});
            let _: i64 = st.rds.run(redis::cmd("LPUSH").arg("orders").arg(py_dumps(&order)).to_owned()).await?;
            Ok(jout(202, json!({"id": id, "status": "queued"})))
        }
        (4, "orders") if segs[3] == "receipt" => {
            if !is_get {
                return Ok(na("GET, HEAD"));
            }
            let p = format!("{}/{}.txt", st.receipts.trim_end_matches('/'), segs[2]);
            let p = if st.receipts.ends_with('/') && st.receipts.len() == 1 { format!("/{}.txt", segs[2]) } else { p };
            if tokio::fs::metadata(&p).await.is_err() {
                return Ok(jout(404, json!({"detail": "receipt not ready"})));
            }
            let bytes = tokio::fs::read(&p).await.map_err(|e| E::Internal(e.to_string()))?;
            let s = String::from_utf8(bytes).map_err(|e| E::Internal(e.to_string()))?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Out { status: 200, ctype: "text/plain; charset=utf-8", body: s.into_bytes(), allow: None })
        }
        // paths that match a route pattern only partially
        (3, "orders") | (3, "health") | (3, "metrics") => Ok(nf()),
        _ => Ok(nf()),
    }
}

fn busy(_st: &St) -> Out {
    eprintln!("PoolTimeout: couldn't get a connection after timeout (pool max_size={})", _st.pool_max);
    jout(503, json!({"error": "database busy"}))
}

async fn metrics(st: &St) -> Value {
    let mut out = Map::new();
    {
        let m = st.metrics.lock().unwrap();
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
        let a: i64 = st.rds.run(redis::cmd("LLEN").arg("orders").to_owned()).await.map_err(ee)?;
        let b: i64 = st.rds.run(redis::cmd("LLEN").arg("orders:processing").to_owned()).await.map_err(ee)?;
        let c: i64 = st.rds.run(redis::cmd("LLEN").arg("orders:failed").to_owned()).await.map_err(ee)?;
        Ok::<_, String>(json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}))
    };
    match q.await {
        Ok(v) => out.insert("queue".into(), v),
        Err(e) => out.insert("queue".into(), json!({ "error": e })),
    };
    Value::Object(out)
}
fn ee(e: E) -> String {
    match e {
        E::Cache => "cache error".into(),
        E::Internal(s) => s,
    }
}

async fn entry(st: Arc<St>, req: Request<Body>) -> Response<Body> {
    let method = req.method().as_str().to_string();
    let raw = req.uri().path().to_string();
    let path = percent_decode_str(&raw).decode_utf8_lossy().into_owned();
    let query = req.uri().query().unwrap_or("").to_string();
    let body = to_bytes(req.into_body(), usize::MAX).await.map(|b| b.to_vec()).unwrap_or_default();
    let route = path.split('/').nth(1).map(|s| if s.is_empty() { "root" } else { s }).unwrap_or("root").to_string();
    let start = Instant::now();
    let res = handle(st.clone(), method, path, query, body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (out, exc) = match res {
        Ok(o) => (o, false),
        Err(E::Cache) => {
            eprintln!("redis error");
            (jout(500, json!({"error": "cache error"})), false)
        }
        Err(E::Internal(m)) => {
            eprintln!("unhandled error: {}", m);
            (jout(500, json!({"error": "internal error"})), true)
        }
    };
    {
        let mut m = st.metrics.lock().unwrap();
        if exc {
            *m.errors.entry(route).or_default() += 1;
        } else {
            let d = m.lat.entry(route.clone()).or_default();
            d.push_back(ms);
            if d.len() > 500 {
                d.pop_front();
            }
            *m.count.entry(route.clone()).or_default() += 1;
            if out.status >= 500 {
                *m.errors.entry(route).or_default() += 1;
            }
        }
    }
    let mut r = Response::new(Body::from(out.body));
    *r.status_mut() = StatusCode::from_u16(out.status).unwrap();
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(out.ctype));
    if let Some(a) = out.allow {
        r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(a));
    }
    r
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let dsn = format!(
        "host={} port={} dbname={} user={} password={} connect_timeout=2",
        std::env::var("DB_HOST").expect("DB_HOST"),
        env("DB_PORT", "5432"),
        std::env::var("DB_NAME").expect("DB_NAME"),
        std::env::var("DB_USER").expect("DB_USER"),
        std::env::var("DB_PASSWORD").expect("DB_PASSWORD"),
    );
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap();
    let timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap();
    let redis_url = std::env::var("REDIS_URL").expect("REDIS_URL");
    let st = Arc::new(St {
        pool: Pool {
            sem: Semaphore::new(pool_max),
            idle: StdMutex::new(Vec::new()),
            dsn: dsn.clone(),
            timeout: Duration::from_secs_f64(timeout),
        },
        pool_max,
        rds: Rds { client: redis::Client::open(redis_url).expect("redis url"), slot: Mutex::new(None) },
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: StdMutex::new(Metrics::default()),
    });
    {
        let st = st.clone();
        tokio::spawn(async move {
            if let Ok(c) = pg_connect(&st.pool.dsn).await {
                st.pool.idle.lock().unwrap().push(c);
            }
        });
    }
    eprintln!("api started pool_max={}", pool_max);
    let app = Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move { entry(st, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
