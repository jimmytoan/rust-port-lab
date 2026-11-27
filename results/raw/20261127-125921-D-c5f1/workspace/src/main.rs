use axum::body::Body;
use axum::http::{header, HeaderValue, Method, Request, Response, StatusCode};
use axum::Router;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::{NoTls, Statement};

// ---------------------------------------------------------------- errors
enum Fail {
    Internal(String), // unhandled exception -> ServerErrorMiddleware (not counted by metrics middleware)
    Cache(String),    // redis ResponseError handler (500 "cache error")
    Busy,             // PoolTimeout handler (503)
}

// ---------------------------------------------------------------- python-style json.dumps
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
        for ch in s.chars() {
            if ch.is_ascii() {
                let mut b = [0u8; 4];
                w.write_all(ch.encode_utf8(&mut b).as_bytes())?;
            } else {
                for u in ch.encode_utf16(&mut buf) {
                    write!(w, "\\u{:04x}", u)?;
                }
            }
        }
        Ok(())
    }
}
fn py_dumps(v: &Value) -> String {
    let mut out = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut out, PyFmt);
    serde::Serialize::serialize(v, &mut ser).unwrap();
    String::from_utf8(out).unwrap()
}

fn py_float(f: f64) -> String {
    let s = format!("{:?}", f);
    if let Some(i) = s.find('e') {
        let (m, e) = s.split_at(i);
        let e = &e[1..];
        let (sign, digits) = if let Some(d) = e.strip_prefix('-') { ("-", d) } else { ("+", e) };
        let digits = if digits.len() < 2 { format!("0{}", digits) } else { digits.to_string() };
        format!("{}e{}{}", m, sign, digits)
    } else {
        s
    }
}
fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if let Some(f) = n.as_f64().filter(|_| n.is_f64()) { py_float(f) } else { n.to_string() }
        }
        Value::String(s) => {
            let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
            let mut o = String::new();
            o.push(q);
            for c in s.chars() {
                match c {
                    '\\' => o.push_str("\\\\"),
                    '\n' => o.push_str("\\n"),
                    '\r' => o.push_str("\\r"),
                    '\t' => o.push_str("\\t"),
                    c if c == q => { o.push('\\'); o.push(c) }
                    c => o.push(c),
                }
            }
            o.push(q);
            o
        }
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, v)| format!("{}: {}", py_repr(&Value::String(k.clone())), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}
fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

// ---------------------------------------------------------------- pg pool
struct PgConn {
    client: tokio_postgres::Client,
    stmts: HashMap<&'static str, Statement>,
}
struct PgGuard {
    conn: Option<PgConn>,
    pool: Arc<PgPool>,
    _permit: OwnedSemaphorePermit,
}
impl Drop for PgGuard {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            if !c.client.is_closed() {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}
struct PgPool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<PgConn>>,
    dsn: String,
    timeout: Duration,
}
impl PgPool {
    async fn connect(&self, limit: Duration) -> Result<PgConn, ()> {
        let fut = tokio_postgres::connect(&self.dsn, NoTls);
        match tokio::time::timeout(limit, fut).await {
            Ok(Ok((client, conn))) => {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                Ok(PgConn { client, stmts: HashMap::new() })
            }
            _ => Err(()),
        }
    }
    async fn get(self: &Arc<Self>) -> Result<PgGuard, Fail> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::Busy),
        };
        loop {
            let cand = self.idle.lock().unwrap().pop();
            if let Some(c) = cand {
                return Ok(PgGuard { conn: Some(c), pool: self.clone(), _permit: permit });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Fail::Busy);
            }
            match self.connect(remaining.min(Duration::from_secs(2))).await {
                Ok(c) => return Ok(PgGuard { conn: Some(c), pool: self.clone(), _permit: permit }),
                Err(()) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(Fail::Busy);
                    }
                    tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
                }
            }
        }
    }
}
impl PgGuard {
    async fn stmt(&mut self, key: &'static str, sql: &str) -> Result<Statement, Fail> {
        let c = self.conn.as_mut().unwrap();
        if let Some(s) = c.stmts.get(key) {
            return Ok(s.clone());
        }
        let s = c.client.prepare(sql).await.map_err(|e| self.bad(e))?;
        self.conn.as_mut().unwrap().stmts.insert(key, s.clone());
        Ok(s)
    }
    fn bad(&self, e: tokio_postgres::Error) -> Fail {
        Fail::Internal(e.to_string())
    }
    async fn query(
        &mut self,
        key: &'static str,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<tokio_postgres::Row>, Fail> {
        let st = self.stmt(key, sql).await?;
        let r = self.conn.as_ref().unwrap().client.query(&st, params).await;
        r.map_err(|e| self.bad(e))
    }
}

// ---------------------------------------------------------------- state
#[derive(Default)]
struct Metrics {
    lat: Vec<(String, VecDeque<f64>)>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}
struct State {
    pg: Arc<PgPool>,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

impl State {
    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = match tokio::time::timeout(Duration::from_secs(5), self.redis.get_multiplexed_async_connection()).await {
            Ok(r) => r?,
            Err(_) => return Err(redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"))),
        };
        *g = Some(c.clone());
        Ok(c)
    }
    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, redis::RedisError> {
        let mut c = self.rconn().await?;
        let r: Result<T, redis::RedisError> = cmd.query_async(&mut c).await;
        if let Err(e) = &r {
            if is_conn_err(e) {
                *self.rconn.lock().await = None;
            }
        }
        r
    }
}
fn is_conn_err(e: &redis::RedisError) -> bool {
    e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout()
        || matches!(e.kind(), redis::ErrorKind::BusyLoadingError)
}
fn rfail(e: redis::RedisError) -> Fail {
    if is_conn_err(&e) { Fail::Internal(e.to_string()) } else { Fail::Cache(e.to_string()) }
}

// ---------------------------------------------------------------- responses
fn json_resp(status: u16, v: &Value) -> Response<Body> {
    let mut r = Response::new(Body::from(serde_json::to_vec(v).unwrap()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}
fn detail(status: u16, msg: &str) -> Response<Body> {
    json_resp(status, &json!({"detail": msg}))
}
fn internal() -> Response<Body> {
    json_resp(500, &json!({"error": "internal error"}))
}

// ---------------------------------------------------------------- routing
#[derive(Clone, Copy, PartialEq)]
enum R {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    Orders,
    Receipt,
}
const ROUTES: &[(R, &str, &str)] = &[
    (R::Health, "GET", "/health"),
    (R::Metrics, "GET", "/metrics"),
    (R::Products, "GET", "/products"),
    (R::Product, "GET", "/products/{}"),
    (R::CartPost, "POST", "/cart/{}"),
    (R::CartGet, "GET", "/cart/{}"),
    (R::Orders, "POST", "/orders"),
    (R::Receipt, "GET", "/orders/{}/receipt"),
];
fn pat_match(pat: &str, path: &str) -> Option<Vec<String>> {
    let ps: Vec<&str> = pat.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut params = vec![];
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            params.push(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(params)
}
enum Found {
    Full(R, Vec<String>),
    Partial(&'static str),
    No,
}
fn find(path: &str, method: &str) -> Found {
    let mut partial = None;
    for (r, m, pat) in ROUTES {
        if let Some(p) = pat_match(pat, path) {
            if *m == method {
                return Found::Full(*r, p);
            }
            if partial.is_none() {
                partial = Some(*m);
            }
        }
    }
    match partial {
        Some(m) => Found::Partial(m),
        None => Found::No,
    }
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

fn parse_pid(s: &str) -> Option<Option<i64>> {
    // Some(Some(n)) = int fits i64, Some(None) = valid int out of range, None = invalid
    let t = s.trim();
    let (sign, rest) = match t.as_bytes().first() {
        Some(b'+') => (false, &t[1..]),
        Some(b'-') => (true, &t[1..]),
        _ => (false, t),
    };
    let (intpart, frac) = match rest.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    if intpart.is_empty() || !intpart.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(f) = frac {
        if !f.bytes().all(|b| b == b'0') {
            return None;
        }
    }
    let txt = format!("{}{}", if sign { "-" } else { "" }, intpart);
    Some(txt.parse::<i64>().ok())
}

async fn handle(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let raw_path = parts.uri.path().to_string();
    let path = decode(&raw_path);
    let route = path.split('/').nth(1).unwrap_or("").to_string();
    let route = if route.is_empty() { "root".to_string() } else { route };
    let method = parts.method.as_str().to_string();
    let start = Instant::now();

    let res: Result<Response<Body>, Fail> = dispatch(&st, &parts, body, &path, &method).await;
    let (resp, generic_err) = match res {
        Ok(r) => (r, false),
        Err(Fail::Internal(m)) => {
            eprintln!("ERROR api unhandled error: {}", m);
            (internal(), true)
        }
        Err(Fail::Cache(m)) => {
            eprintln!("ERROR api redis error: {}", m);
            (json_resp(500, &json!({"error": "cache error"})), false)
        }
        Err(Fail::Busy) => {
            eprintln!("ERROR api PoolTimeout");
            (json_resp(503, &json!({"error": "database busy"})), false)
        }
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut m = st.metrics.lock().unwrap();
        if generic_err {
            *m.errors.entry(route).or_insert(0) += 1;
        } else {
            match m.lat.iter_mut().find(|(k, _)| *k == route) {
                Some((_, d)) => {
                    if d.len() >= 500 {
                        d.pop_front();
                    }
                    d.push_back(ms);
                }
                None => m.lat.push((route.clone(), VecDeque::from([ms]))),
            }
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if resp.status().as_u16() >= 500 {
                *m.errors.entry(route).or_insert(0) += 1;
            }
        }
    }
    resp
}

async fn read_json(body: Body) -> Result<Value, Fail> {
    let b = axum::body::to_bytes(body, usize::MAX).await.map_err(|e| Fail::Internal(e.to_string()))?;
    serde_json::from_slice::<Value>(&b).map_err(|e| Fail::Internal(e.to_string()))
}
fn key<'a>(v: &'a Value, k: &str) -> Result<&'a Value, Fail> {
    match v {
        Value::Object(m) => m.get(k).ok_or_else(|| Fail::Internal(format!("KeyError {}", k))),
        _ => Err(Fail::Internal("TypeError".into())),
    }
}

async fn dispatch(
    st: &Arc<State>,
    parts: &axum::http::request::Parts,
    body: Body,
    path: &str,
    method: &str,
) -> Result<Response<Body>, Fail> {
    let found = match find(path, method) {
        Found::No => {
            // redirect_slashes
            let alt = if let Some(p) = path.strip_suffix('/') { p.to_string() } else { format!("{}/", path) };
            if !matches!(find(&alt, method), Found::No) && !alt.is_empty() {
                let host = parts.headers.get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost");
                let q = parts.uri.query().map(|q| format!("?{}", q)).unwrap_or_default();
                let mut r = Response::new(Body::empty());
                *r.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                let loc = format!("http://{}{}{}", host, alt, q);
                if let Ok(v) = HeaderValue::from_str(&loc) {
                    r.headers_mut().insert(header::LOCATION, v);
                }
                return Ok(r);
            }
            return Ok(detail(404, "Not Found"));
        }
        Found::Partial(m) => {
            let mut r = detail(405, "Method Not Allowed");
            r.headers_mut().insert(header::ALLOW, HeaderValue::from_str(m).unwrap());
            return Ok(r);
        }
        Found::Full(r, p) => (r, p),
    };
    let (r, params) = found;
    match r {
        R::Health => Ok(json_resp(200, &json!({"status": "ok"}))),
        R::Metrics => {
            let mut out = Map::new();
            {
                let m = st.metrics.lock().unwrap();
                for (route, samples) in m.lat.iter() {
                    let mut s: Vec<f64> = samples.iter().cloned().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let r1 = |x: f64| (x * 10.0).round() / 10.0;
                    let p95i = (((s.len() as f64) * 0.95) as i64 - 1).rem_euclid(s.len() as i64) as usize;
                    out.insert(
                        route.clone(),
                        json!({
                            "count": m.count.get(route).copied().unwrap_or(0),
                            "errors": m.errors.get(route).copied().unwrap_or(0),
                            "p50_ms": r1(s[s.len() / 2]),
                            "p95_ms": r1(s[p95i]),
                        }),
                    );
                }
            }
            let mut q = Map::new();
            let mut err = None;
            for (name, k) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
                match st.rcmd::<i64>(redis::cmd("LLEN").arg(k)).await {
                    Ok(n) => {
                        q.insert(name.into(), json!(n));
                    }
                    Err(e) => {
                        err = Some(e.to_string());
                        break;
                    }
                }
            }
            out.insert("queue".into(), match err { Some(e) => json!({"error": e}), None => Value::Object(q) });
            Ok(json_resp(200, &Value::Object(out)))
        }
        R::Products => {
            let mut cat = "cat-1".to_string();
            if let Some(q) = parts.uri.query() {
                for (k, v) in form_urlencoded::parse(q.as_bytes()) {
                    if k == "category" {
                        cat = v.into_owned();
                    }
                }
            }
            let mut g = st.pg.get().await?;
            let rows = g
                .query(
                    "list",
                    "SELECT id, name, price::text AS p FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
                    &[&cat],
                )
                .await?;
            let mut arr = Vec::with_capacity(rows.len());
            for r in rows {
                let id = pg_int(&r, 0)?;
                let name: Option<String> = r.try_get(1).map_err(|e| Fail::Internal(e.to_string()))?;
                let price: String = r.try_get(2).map_err(|e| Fail::Internal(e.to_string()))?;
                let price: f64 = price.parse().map_err(|_| Fail::Internal("price".into()))?;
                arr.push(json!({"id": id, "name": name, "price": price}));
            }
            drop(g);
            Ok(json_resp(200, &Value::Array(arr)))
        }
        R::Product => {
            let raw = &params[0];
            let pid = match parse_pid(raw) {
                None => {
                    return Ok(json_resp(
                        422,
                        &json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw}]}),
                    ))
                }
                Some(p) => p,
            };
            let mut g = st.pg.get().await?;
            g.query("sleep", "SELECT pg_sleep(0.05)", &[]).await?;
            let rows = match pid {
                Some(n) => {
                    g.query("one", "SELECT id, name, price::text, category FROM products WHERE id = $1::bigint", &[&n])
                        .await?
                }
                None => vec![],
            };
            drop(g);
            let Some(r) = rows.first() else { return Ok(detail(404, "Not Found")) };
            let id = pg_int(r, 0)?;
            let name: Option<String> = r.try_get(1).map_err(|e| Fail::Internal(e.to_string()))?;
            let price: String = r.try_get(2).map_err(|e| Fail::Internal(e.to_string()))?;
            let price: f64 = price.parse().map_err(|_| Fail::Internal("price".into()))?;
            let cat: Option<String> = r.try_get(3).map_err(|e| Fail::Internal(e.to_string()))?;
            Ok(json_resp(200, &json!({"id": id, "name": name, "price": price, "category": cat})))
        }
        R::CartPost => {
            let user = &params[0];
            let body = read_json(body).await?;
            let pid = py_str(key(&body, "product_id")?);
            let ckey = format!("cart:{}", user);
            st.rcmd::<i64>(redis::cmd("HSET").arg(&ckey).arg(pid).arg(py_dumps(&body))).await.map_err(rfail)?;
            st.rcmd::<i64>(redis::cmd("EXPIRE").arg(&ckey).arg(3600)).await.map_err(rfail)?;
            Ok(json_resp(200, &json!({"ok": true})))
        }
        R::CartGet => {
            let ckey = format!("cart:{}", params[0]);
            let items: Vec<(String, String)> = st.rcmd(redis::cmd("HGETALL").arg(&ckey)).await.map_err(rfail)?;
            let mut out = Map::new();
            for (k, v) in items {
                let v: Value = serde_json::from_str(&v).map_err(|e| Fail::Internal(e.to_string()))?;
                out.insert(k, v);
            }
            Ok(json_resp(200, &Value::Object(out)))
        }
        R::Orders => {
            let body = read_json(body).await?;
            let user_id = key(&body, "user_id")?.clone();
            let items = key(&body, "items")?.clone();
            let id = uuid::Uuid::new_v4().to_string();
            let mut order = Map::new();
            order.insert("id".into(), json!(id));
            order.insert("user_id".into(), user_id);
            order.insert("items".into(), items);
            st.rcmd::<i64>(redis::cmd("LPUSH").arg("orders").arg(py_dumps(&Value::Object(order)))).await.map_err(rfail)?;
            Ok(json_resp(202, &json!({"id": id, "status": "queued"})))
        }
        R::Receipt => {
            let p = std::path::Path::new(&st.receipts).join(format!("{}.txt", params[0]));
            if !tokio::fs::try_exists(&p).await.unwrap_or(false) {
                return Ok(detail(404, "receipt not ready"));
            }
            let bytes = tokio::fs::read(&p).await.map_err(|e| Fail::Internal(e.to_string()))?;
            let s = String::from_utf8(bytes).map_err(|e| Fail::Internal(e.to_string()))?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            let mut r = Response::new(Body::from(s));
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
            Ok(r)
        }
    }
}

fn pg_int(r: &tokio_postgres::Row, i: usize) -> Result<i64, Fail> {
    if let Ok(v) = r.try_get::<_, i64>(i) {
        return Ok(v);
    }
    if let Ok(v) = r.try_get::<_, i32>(i) {
        return Ok(v as i64);
    }
    r.try_get::<_, i16>(i).map(|v| v as i64).map_err(|e| Fail::Internal(e.to_string()))
}

fn env(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k))
}
fn envd(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let dsn = format!(
        "host={} port={} dbname={} user={} password={} connect_timeout=2",
        env("DB_HOST"),
        envd("DB_PORT", "5432"),
        env("DB_NAME"),
        env("DB_USER"),
        env("DB_PASSWORD")
    );
    let pool_max: usize = envd("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = envd("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pg = Arc::new(PgPool {
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(vec![]),
        dsn,
        timeout: Duration::from_secs_f64(pool_timeout),
    });
    let st = Arc::new(State {
        pg: pg.clone(),
        redis: redis::Client::open(env("REDIS_URL")).expect("REDIS_URL"),
        rconn: tokio::sync::Mutex::new(None),
        receipts: envd("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    // warm one connection (min_size=1)
    {
        let pg = pg.clone();
        tokio::spawn(async move {
            if let Ok(c) = pg.connect(Duration::from_secs(2)).await {
                pg.idle.lock().unwrap().push(c);
            }
        });
    }
    let app = Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move {
            // run to completion even if the client disconnects, like the Python service
            match tokio::spawn(handle(st, req)).await {
                Ok(r) => r,
                Err(_) => internal(),
            }
        }
    });
    let _ = Method::GET;
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    eprintln!("api started pool_max={}", pool_max);
    axum::serve(l, app).await.unwrap();
}
