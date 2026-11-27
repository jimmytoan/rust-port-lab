use axum::{body::Bytes, http::{HeaderValue, Method, StatusCode, Uri}, response::Response, Router};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AMutex;
use tokio_postgres::NoTls;

struct Pool {
    idle: Mutex<Vec<tokio_postgres::Client>>,
    total: Mutex<usize>,
    max: usize,
    timeout: Duration,
    dsn: String,
}

struct Guard<'a> {
    pool: &'a Pool,
    client: Option<tokio_postgres::Client>,
}
impl<'a> Drop for Guard<'a> {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if c.is_closed() {
                *self.pool.total.lock().unwrap() -= 1;
            } else {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}

async fn connect(dsn: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (c, conn) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}

impl Pool {
    async fn get(&self) -> Option<Guard<'_>> {
        let deadline = Instant::now() + self.timeout;
        loop {
            let c = self.idle.lock().unwrap().pop();
            if let Some(c) = c {
                return Some(Guard { pool: self, client: Some(c) });
            }
            let reserved = {
                let mut t = self.total.lock().unwrap();
                if *t < self.max {
                    *t += 1;
                    true
                } else {
                    false
                }
            };
            if reserved {
                match tokio::time::timeout(Duration::from_secs(2), connect(&self.dsn)).await {
                    Ok(Ok(c)) => return Some(Guard { pool: self, client: Some(c) }),
                    _ => {
                        *self.total.lock().unwrap() -= 1;
                    }
                }
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(if reserved { 200 } else { 10 })).await;
            if Instant::now() >= deadline {
                return None;
            }
        }
    }
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    redis: redis::Client,
    ridle: AMutex<Vec<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

enum RErr {
    Generic,
    Cache,
    Busy,
}
type R = Result<Response, RErr>;

fn resp(status: u16, ct: Option<&str>, body: String) -> Response {
    let mut r = Response::new(axum::body::Body::from(body));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    if let Some(ct) = ct {
        r.headers_mut().insert("content-type", HeaderValue::from_str(ct).unwrap());
    }
    r
}
fn jr(status: u16, v: Value) -> Response {
    resp(status, Some("application/json"), v.to_string())
}

impl App {
    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        if let Some(c) = self.ridle.lock().await.pop() {
            return Ok(c);
        }
        self.redis.get_multiplexed_async_connection().await
    }
    async fn rcmd(&self, cmd: &mut redis::Cmd) -> Result<redis::Value, RErr> {
        let mut c = self.rconn().await.map_err(|_| RErr::Generic)?;
        match cmd.query_async::<redis::Value>(&mut c).await {
            Ok(v) => {
                self.ridle.lock().await.push(c);
                Ok(v)
            }
            Err(e) => {
                if e.code().is_some() {
                    self.ridle.lock().await.push(c);
                    eprintln!("redis error: {e}");
                    Err(RErr::Cache)
                } else {
                    Err(RErr::Generic)
                }
            }
        }
    }
    async fn llen(&self, k: &str) -> Result<i64, String> {
        let mut c = self.rconn().await.map_err(|e| e.to_string())?;
        match redis::cmd("LLEN").arg(k).query_async::<i64>(&mut c).await {
            Ok(v) => {
                self.ridle.lock().await.push(c);
                Ok(v)
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

fn py_float(f: f64) -> String {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e16 {
        format!("{:.1}", f)
    } else {
        format!("{:?}", f)
    }
}
fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if n.is_f64() { py_float(n.as_f64().unwrap()) } else { n.to_string() }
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

fn parse_int(s: &str) -> Option<i128> {
    let t = s.trim();
    let d = t.strip_prefix('+').or_else(|| t.strip_prefix('-')).unwrap_or(t);
    if d.is_empty() || !d.bytes().all(|b| b.is_ascii_digit()) || d.len() > 30 {
        return None;
    }
    t.parse::<i128>().ok()
}

async fn products(app: &App, query: Option<&str>) -> R {
    let mut cat = "cat-1".to_string();
    if let Some(q) = query {
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            if k == "category" {
                cat = v.into_owned();
            }
        }
    }
    let g = match app.pool.get().await {
        Some(g) => g,
        None => return Err(RErr::Busy),
    };
    let rows = g
        .client
        .as_ref()
        .unwrap()
        .query(
            "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await
        .map_err(|e| {
            eprintln!("db error: {e}");
            RErr::Generic
        })?;
    let out: Vec<Value> = rows
        .iter()
        .map(|r| {
            let id: i64 = r.get(0);
            let name: Option<String> = r.get(1);
            let price: Option<f64> = r.get(2);
            json!({"id": id, "name": name, "price": price})
        })
        .collect();
    Ok(jr(200, Value::Array(out)))
}

async fn product(app: &App, pid: &str) -> R {
    let n = match parse_int(pid) {
        Some(n) => n,
        None => {
            return Ok(jr(
                422,
                json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
                "msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}),
            ))
        }
    };
    let g = match app.pool.get().await {
        Some(g) => g,
        None => return Err(RErr::Busy),
    };
    let c = g.client.as_ref().unwrap();
    let ge = |e: tokio_postgres::Error| {
        eprintln!("db error: {e}");
        RErr::Generic
    };
    c.simple_query("SELECT pg_sleep(0.05)").await.map_err(ge)?;
    let row = if n > i64::MAX as i128 || n < i64::MIN as i128 {
        None
    } else {
        let n = n as i64;
        c.query_opt(
            "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8",
            &[&n],
        )
        .await
        .map_err(ge)?
    };
    match row {
        None => Ok(jr(404, json!({"detail":"Not Found"}))),
        Some(r) => {
            let id: i64 = r.get(0);
            let name: Option<String> = r.get(1);
            let price: Option<f64> = r.get(2);
            let cat: Option<String> = r.get(3);
            Ok(jr(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
    }
}

async fn add_cart(app: &App, user: &str, body: &[u8]) -> R {
    let v: Value = serde_json::from_slice(body).map_err(|_| RErr::Generic)?;
    let pid = v.as_object().and_then(|o| o.get("product_id")).ok_or(RErr::Generic)?;
    let key = format!("cart:{user}");
    app.rcmd(redis::cmd("HSET").arg(&key).arg(py_str(pid)).arg(v.to_string())).await?;
    app.rcmd(redis::cmd("EXPIRE").arg(&key).arg(3600)).await?;
    Ok(jr(200, json!({"ok": true})))
}

async fn get_cart(app: &App, user: &str) -> R {
    let key = format!("cart:{user}");
    let v = app.rcmd(redis::cmd("HGETALL").arg(&key)).await?;
    let items: Vec<redis::Value> = match v {
        redis::Value::Array(a) => a,
        redis::Value::Map(m) => m.into_iter().flat_map(|(a, b)| [a, b]).collect(),
        _ => vec![],
    };
    let s = |v: &redis::Value| -> Option<String> {
        match v {
            redis::Value::BulkString(b) => String::from_utf8(b.clone()).ok(),
            redis::Value::SimpleString(s) => Some(s.clone()),
            _ => None,
        }
    };
    let mut out = Map::new();
    for p in items.chunks(2) {
        if p.len() < 2 {
            break;
        }
        let k = s(&p[0]).ok_or(RErr::Generic)?;
        let val = s(&p[1]).ok_or(RErr::Generic)?;
        out.insert(k, serde_json::from_str(&val).map_err(|_| RErr::Generic)?);
    }
    Ok(jr(200, Value::Object(out)))
}

async fn create_order(app: &App, body: &[u8]) -> R {
    let v: Value = serde_json::from_slice(body).map_err(|_| RErr::Generic)?;
    let o = v.as_object().ok_or(RErr::Generic)?;
    let uid = o.get("user_id").ok_or(RErr::Generic)?;
    let items = o.get("items").ok_or(RErr::Generic)?;
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": uid, "items": items});
    app.rcmd(redis::cmd("LPUSH").arg("orders").arg(order.to_string())).await?;
    Ok(jr(202, json!({"id": id, "status": "queued"})))
}

fn receipt(app: &App, oid: &str) -> R {
    let path = format!("{}/{}.txt", app.receipts.trim_end_matches('/'), oid);
    let path = if app.receipts.ends_with('/') || app.receipts.is_empty() { format!("{}{}.txt", app.receipts, oid) } else { path };
    if !std::path::Path::new(&path).exists() {
        return Ok(jr(404, json!({"detail":"receipt not ready"})));
    }
    let b = std::fs::read(&path).map_err(|_| RErr::Generic)?;
    let s = String::from_utf8(b).map_err(|_| RErr::Generic)?;
    let s = s.replace("\r\n", "\n").replace('\r', "\n");
    Ok(resp(200, Some("text/plain; charset=utf-8"), s))
}

async fn metrics(app: &App) -> R {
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
        Ok::<_, String>(json!({
            "orders_pending": app.llen("orders").await?,
            "orders_processing": app.llen("orders:processing").await?,
            "orders_failed": app.llen("orders:failed").await?,
        }))
    }
    .await;
    out.insert("queue".into(), q.unwrap_or_else(|e| json!({"error": e})));
    Ok(jr(200, Value::Object(out)))
}

fn nf() -> Response {
    jr(404, json!({"detail":"Not Found"}))
}
fn mna(allow: &str) -> Response {
    let mut r = jr(405, json!({"detail":"Method Not Allowed"}));
    r.headers_mut().insert("allow", HeaderValue::from_str(allow).unwrap());
    r
}

async fn route(app: &App, method: &Method, path: &str, query: Option<&str>, body: &[u8]) -> R {
    let segs: Vec<&str> = path.split('/').collect();
    let get = method == Method::GET || method == Method::HEAD;
    let post = method == Method::POST;
    let ne = |i: usize| segs.get(i).map_or(false, |s| !s.is_empty());
    match (segs.len(), segs.get(1).copied().unwrap_or("")) {
        (2, "health") => if get { Ok(jr(200, json!({"status":"ok"}))) } else { Ok(mna("GET, HEAD")) },
        (2, "metrics") => if get { metrics(app).await } else { Ok(mna("GET, HEAD")) },
        (2, "products") => if get { products(app, query).await } else { Ok(mna("GET, HEAD")) },
        (3, "products") if ne(2) => if get { product(app, segs[2]).await } else { Ok(mna("GET, HEAD")) },
        (3, "cart") if ne(2) => {
            if post { add_cart(app, segs[2], body).await }
            else if get { get_cart(app, segs[2]).await }
            else { Ok(mna("POST")) }
        }
        (2, "orders") => if post { create_order(app, body).await } else { Ok(mna("POST")) },
        (4, "orders") if ne(2) && segs[3] == "receipt" => if get { receipt(app, segs[2]) } else { Ok(mna("GET, HEAD")) },
        _ => {
            if path.len() > 1 && path.ends_with('/') {
                let st = path.trim_end_matches('/');
                let known = matches!(st, "/health" | "/metrics" | "/products" | "/orders")
                    || (st.starts_with("/products/") && st.matches('/').count() == 2)
                    || (st.starts_with("/cart/") && st.matches('/').count() == 2)
                    || (st.starts_with("/orders/") && st.ends_with("/receipt") && st.matches('/').count() == 3);
                if known && path.matches('/').count() == st.matches('/').count() + 1 {
                    let mut r = resp(307, None, String::new());
                    let loc = match query { Some(q) => format!("{st}?{q}"), None => st.to_string() };
                    r.headers_mut().insert("location", HeaderValue::from_str(&loc).unwrap());
                    return Ok(r);
                }
            }
            Ok(nf())
        }
    }
}

async fn handle(app: Arc<App>, method: Method, uri: Uri, body: Bytes) -> Response {
    let raw = uri.path();
    let path = percent_encoding::percent_decode_str(raw).decode_utf8_lossy().into_owned();
    let rname = {
        let s = path.split('/').nth(1).unwrap_or("");
        if s.is_empty() { "root".to_string() } else { s.to_string() }
    };
    let start = Instant::now();
    let res = route(&app, &method, &path, uri.query(), &body).await;
    let r = match res {
        Ok(r) => r,
        Err(RErr::Busy) => {
            eprintln!("PoolTimeout: couldn't get a connection after {:.1} sec", app.pool.timeout.as_secs_f64());
            jr(503, json!({"error":"database busy"}))
        }
        Err(RErr::Cache) => jr(500, json!({"error":"cache error"})),
        Err(RErr::Generic) => {
            *app.metrics.lock().unwrap().errors.entry(rname).or_insert(0) += 1;
            return jr(500, json!({"error":"internal error"}));
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut m = app.metrics.lock().unwrap();
    let l = m.lat.entry(rname.clone()).or_default();
    l.push_back(ms);
    if l.len() > 500 {
        l.pop_front();
    }
    *m.count.entry(rname.clone()).or_insert(0) += 1;
    if r.status().as_u16() >= 500 {
        *m.errors.entry(rname).or_insert(0) += 1;
    }
    r
}

fn env(k: &str, d: Option<&str>) -> String {
    std::env::var(k).unwrap_or_else(|_| d.unwrap_or_else(|| panic!("missing {k}")).to_string())
}

#[tokio::main]
async fn main() {
    let dsn = format!(
        "host={} port={} dbname={} user={} password={} connect_timeout=2",
        env("DB_HOST", None),
        env("DB_PORT", Some("5432")),
        env("DB_NAME", None),
        env("DB_USER", None),
        env("DB_PASSWORD", None)
    );
    let pool = Pool {
        idle: Mutex::new(vec![]),
        total: Mutex::new(0),
        max: env("DB_POOL_MAX", Some("10")).parse().unwrap(),
        timeout: Duration::from_secs_f64(env("DB_POOL_TIMEOUT", Some("3")).parse().unwrap()),
        dsn,
    };
    let app = Arc::new(App {
        pool,
        redis: redis::Client::open(env("REDIS_URL", None)).unwrap(),
        ridle: AMutex::new(vec![]),
        receipts: env("RECEIPTS_DIR", Some("/data/receipts")),
        metrics: Mutex::new(Metrics::default()),
    });
    // min_size=1: open one connection in the background
    {
        let a = app.clone();
        tokio::spawn(async move {
            *a.pool.total.lock().unwrap() += 1;
            match connect(&a.pool.dsn).await {
                Ok(c) => a.pool.idle.lock().unwrap().push(c),
                Err(e) => {
                    eprintln!("db pool open failed: {e}");
                    *a.pool.total.lock().unwrap() -= 1;
                }
            }
        });
    }
    let a2 = app.clone();
    let router = Router::new().fallback(move |m: Method, u: Uri, b: Bytes| {
        let a = a2.clone();
        async move { handle(a, m, u, b).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
