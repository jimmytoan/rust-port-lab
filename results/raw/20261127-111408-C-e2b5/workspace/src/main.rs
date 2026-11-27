use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, ALLOW, CONTENT_TYPE, LOCATION};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// ---------------------------------------------------------------- errors
enum Fail {
    PoolTimeout,
    Cache,
    Internal,
}

struct Resp {
    status: u16,
    ctype: Option<&'static str>,
    body: String,
    allow: Option<String>,
    location: Option<String>,
}

fn jresp(status: u16, v: Value) -> Resp {
    Resp { status, ctype: Some("application/json"), body: v.to_string(), allow: None, location: None }
}

// ---------------------------------------------------------------- db pool
struct Db {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct Conn<'a> {
    db: &'a Db,
    client: Option<tokio_postgres::Client>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Conn<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if !c.is_closed() {
                self.db.idle.lock().unwrap().push(c);
            }
        }
    }
}

impl Db {
    async fn acquire(&self) -> Result<Conn<'_>, Fail> {
        let start = Instant::now();
        let permit = match tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::PoolTimeout),
        };
        let pooled = self.idle.lock().unwrap().pop();
        let client = match pooled {
            Some(c) => c,
            None => {
                match tokio::time::timeout(Duration::from_secs(2), self.cfg.connect(tokio_postgres::NoTls)).await {
                    Ok(Ok((client, connection))) => {
                        tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        client
                    }
                    _ => {
                        tokio::time::sleep_until((start + self.timeout).into()).await;
                        return Err(Fail::PoolTimeout);
                    }
                }
            }
        };
        Ok(Conn { db: self, client: Some(client), _permit: permit })
    }
}

// ---------------------------------------------------------------- redis
struct Cache {
    client: redis::Client,
    idle: Mutex<Vec<redis::aio::MultiplexedConnection>>,
}

fn classify(e: &redis::RedisError) -> Fail {
    if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout() {
        Fail::Internal
    } else {
        Fail::Cache
    }
}

impl Cache {
    async fn get(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok(c);
        }
        self.client.get_multiplexed_async_connection().await
    }
    fn put(&self, c: redis::aio::MultiplexedConnection) {
        let mut g = self.idle.lock().unwrap();
        if g.len() < 64 {
            g.push(c);
        }
    }
    async fn run<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, redis::RedisError> {
        let mut c = self.get().await?;
        let r = cmd.query_async::<T>(&mut c).await;
        match &r {
            Ok(_) => self.put(c),
            Err(e) => {
                if e.is_io_error() || e.is_connection_dropped() {
                } else {
                    self.put(c)
                }
            }
        }
        r
    }
}

// ---------------------------------------------------------------- metrics
#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    db: Db,
    cache: Cache,
    receipts: String,
    metrics: Mutex<Metrics>,
}

// ---------------------------------------------------------------- helpers
fn pct_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

fn parse_query(q: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        out.push((pct_decode(&k.replace('+', " ")), pct_decode(&v.replace('+', " "))));
    }
    out
}

enum PInt {
    Ok(i64),
    Overflow,
    Invalid,
}

fn digits_ok(s: &str) -> bool {
    if s.is_empty() || s.starts_with('_') || s.ends_with('_') || s.contains("__") {
        return false;
    }
    s.chars().all(|c| c.is_ascii_digit() || c == '_')
}

fn parse_pid(s: &str) -> PInt {
    let t = s.trim();
    let (neg, rest) = if let Some(r) = t.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = t.strip_prefix('+') {
        (false, r)
    } else {
        (false, t)
    };
    let (ip, fp) = match rest.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    if !digits_ok(ip) {
        return PInt::Invalid;
    }
    if let Some(f) = fp {
        if f.is_empty() || !f.chars().all(|c| c == '0') {
            return PInt::Invalid;
        }
    }
    let clean: String = ip.chars().filter(|c| *c != '_').collect();
    let txt = if neg { format!("-{}", clean) } else { clean };
    match txt.parse::<i64>() {
        Ok(v) => PInt::Ok(v),
        Err(_) => PInt::Overflow,
    }
}

fn py_float_repr(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f < 0.0 { "-inf".into() } else { "inf".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let s = format!("{:e}", f);
    let (mant, exp) = s.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap_or(0);
    let (neg, mant) = match mant.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, mant),
    };
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    if (-4..16).contains(&exp) {
        if exp >= 0 {
            let e = exp as usize;
            if digits.len() <= e + 1 {
                out.push_str(&digits);
                out.push_str(&"0".repeat(e + 1 - digits.len()));
                out.push_str(".0");
            } else {
                out.push_str(&digits[..e + 1]);
                out.push('.');
                out.push_str(&digits[e + 1..]);
            }
        } else {
            out.push_str("0.");
            out.push_str(&"0".repeat((-exp - 1) as usize));
            out.push_str(&digits);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
    }
    out
}

fn py_str_repr(s: &str) -> String {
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
            c if (c as u32) < 0x20 || c as u32 == 0x7f => o.push_str(&format!("\\x{:02x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push(q);
    o
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => {
            let t = n.to_string();
            if t.contains(['.', 'e', 'E']) {
                py_float_repr(t.parse::<f64>().unwrap_or(0.0))
            } else if t == "-0" {
                "0".into()
            } else {
                t
            }
        }
        Value::String(s) => py_str_repr(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, v)| format!("{}: {}", py_str_repr(k), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

// ---------------------------------------------------------------- routing
enum Route {
    Health,
    Metrics,
    Products,
    Product(String),
    CartPost(String),
    CartGet(String),
    OrderPost,
    Receipt(String),
}

enum Matched {
    Full(Route),
    Partial(&'static str),
    None,
}

fn seg_param<'a>(parts: &[&'a str], prefix: &str, n: usize) -> Option<&'a str> {
    // parts[0] is "" (leading slash)
    if parts.len() == n && parts[1] == prefix && !parts[2].is_empty() {
        Some(parts[2])
    } else {
        None
    }
}

fn match_route(method: &Method, path: &str) -> Matched {
    let parts: Vec<&str> = path.split('/').collect();
    let m = method.as_str();
    let mut partial: Option<&'static str> = None;
    let mut check = |ok: bool, methods: &'static str, r: Option<Route>| -> Option<Route> {
        if !ok {
            return None;
        }
        if methods == m {
            return r;
        }
        if partial.is_none() {
            partial = Some(methods);
        }
        None
    };
    macro_rules! tryr {
        ($ok:expr, $meth:expr, $r:expr) => {
            if let Some(r) = check($ok, $meth, Some($r)) {
                return Matched::Full(r);
            }
        };
    }
    tryr!(path == "/health", "GET", Route::Health);
    tryr!(path == "/metrics", "GET", Route::Metrics);
    tryr!(path == "/products", "GET", Route::Products);
    if let Some(p) = seg_param(&parts, "products", 3) {
        tryr!(true, "GET", Route::Product(p.to_string()));
    }
    if let Some(p) = seg_param(&parts, "cart", 3) {
        tryr!(true, "POST", Route::CartPost(p.to_string()));
        tryr!(true, "GET", Route::CartGet(p.to_string()));
    }
    tryr!(path == "/orders", "POST", Route::OrderPost);
    if parts.len() == 4 && parts[1] == "orders" && !parts[2].is_empty() && parts[3] == "receipt" {
        tryr!(true, "GET", Route::Receipt(parts[2].to_string()));
    }
    match partial {
        Some(a) => Matched::Partial(a),
        None => Matched::None,
    }
}

// ---------------------------------------------------------------- handlers
async fn parse_body(body: &[u8]) -> Result<Value, Fail> {
    serde_json::from_slice::<Value>(body).map_err(|_| Fail::Internal)
}

async fn handle(st: &State, route: Route, query: &str, body: Bytes) -> Result<Resp, Fail> {
    match route {
        Route::Health => Ok(jresp(200, json!({"status": "ok"}))),
        Route::Metrics => {
            let mut out = Map::new();
            {
                let m = st.metrics.lock().unwrap();
                for route in &m.order {
                    let samples = &m.lat[route];
                    let mut s: Vec<f64> = samples.iter().copied().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                    let (p50, p95) = if s.is_empty() {
                        (Value::Null, Value::Null)
                    } else {
                        let i95 = ((s.len() as f64 * 0.95) as i64 - 1).rem_euclid(s.len() as i64) as usize;
                        (json!((s[s.len() / 2] * 10.0).round() / 10.0), json!((s[i95] * 10.0).round() / 10.0))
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
            let mut q = Map::new();
            let mut err: Option<String> = None;
            for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
                match st.cache.run::<i64>(redis::cmd("LLEN").arg(key)).await {
                    Ok(n) => {
                        q.insert(k.to_string(), json!(n));
                    }
                    Err(e) => {
                        err = Some(e.to_string());
                        break;
                    }
                }
            }
            let qv = match err {
                Some(e) => json!({ "error": e }),
                None => Value::Object(q),
            };
            out.insert("queue".to_string(), qv);
            Ok(jresp(200, Value::Object(out)))
        }
        Route::Products => {
            let mut category = "cat-1".to_string();
            for (k, v) in parse_query(query) {
                if k == "category" {
                    category = v;
                }
            }
            let conn = st.db.acquire().await?;
            let client = conn.client.as_ref().unwrap();
            let rows = client
                .query(
                    "SELECT id, name, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&category],
                )
                .await
                .map_err(|_| Fail::Internal)?;
            let mut arr = Vec::new();
            for r in rows {
                let id: i64 = r.try_get(0).map_err(|_| Fail::Internal)?;
                let name: String = r.try_get(1).map_err(|_| Fail::Internal)?;
                let price: String = r.try_get(2).map_err(|_| Fail::Internal)?;
                let price: f64 = price.parse().map_err(|_| Fail::Internal)?;
                arr.push(json!({"id": id, "name": name, "price": price}));
            }
            Ok(jresp(200, Value::Array(arr)))
        }
        Route::Product(raw) => {
            let pid = match parse_pid(&raw) {
                PInt::Invalid => {
                    return Ok(jresp(
                        422,
                        json!({"detail": [{
                            "type": "int_parsing",
                            "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw
                        }]}),
                    ))
                }
                PInt::Overflow => None,
                PInt::Ok(v) => Some(v),
            };
            let conn = st.db.acquire().await?;
            let client = conn.client.as_ref().unwrap();
            client.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Fail::Internal)?;
            let row = match pid {
                Some(p) => client
                    .query_opt("SELECT id, name, price::text, category FROM products WHERE id = $1", &[&p])
                    .await
                    .map_err(|_| Fail::Internal)?,
                None => None,
            };
            drop(conn);
            match row {
                None => Ok(jresp(404, json!({"detail": "Not Found"}))),
                Some(r) => {
                    let id: i64 = r.try_get(0).map_err(|_| Fail::Internal)?;
                    let name: String = r.try_get(1).map_err(|_| Fail::Internal)?;
                    let price: String = r.try_get(2).map_err(|_| Fail::Internal)?;
                    let price: f64 = price.parse().map_err(|_| Fail::Internal)?;
                    let cat: String = r.try_get(3).map_err(|_| Fail::Internal)?;
                    Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
                }
            }
        }
        Route::CartPost(user) => {
            let body = parse_body(&body).await?;
            let pid = body.as_object().and_then(|o| o.get("product_id")).ok_or(Fail::Internal)?;
            let field = py_str(pid);
            let key = format!("cart:{}", user);
            st.cache
                .run::<i64>(redis::cmd("HSET").arg(&key).arg(&field).arg(body.to_string()))
                .await
                .map_err(|e| classify(&e))?;
            st.cache
                .run::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600))
                .await
                .map_err(|e| classify(&e))?;
            Ok(jresp(200, json!({"ok": true})))
        }
        Route::CartGet(user) => {
            let key = format!("cart:{}", user);
            let items: Vec<(String, String)> = st
                .cache
                .run(redis::cmd("HGETALL").arg(&key))
                .await
                .map_err(|e| classify(&e))?;
            let mut out = Map::new();
            for (k, v) in items {
                let pv: Value = serde_json::from_str(&v).map_err(|_| Fail::Internal)?;
                out.insert(k, pv);
            }
            Ok(jresp(200, Value::Object(out)))
        }
        Route::OrderPost => {
            let body = parse_body(&body).await?;
            let o = body.as_object().ok_or(Fail::Internal)?;
            let user_id = o.get("user_id").ok_or(Fail::Internal)?;
            let items = o.get("items").ok_or(Fail::Internal)?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": id, "user_id": user_id, "items": items});
            st.cache
                .run::<i64>(redis::cmd("LPUSH").arg("orders").arg(order.to_string()))
                .await
                .map_err(|e| classify(&e))?;
            Ok(jresp(202, json!({"id": id, "status": "queued"})))
        }
        Route::Receipt(oid) => {
            let dir = &st.receipts;
            let path = if dir.ends_with('/') { format!("{}{}.txt", dir, oid) } else { format!("{}/{}.txt", dir, oid) };
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(jresp(404, json!({"detail": "receipt not ready"})));
            }
            let bytes = tokio::fs::read(&path).await.map_err(|_| Fail::Internal)?;
            let text = String::from_utf8(bytes).map_err(|_| Fail::Internal)?;
            let text = text.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Resp { status: 200, ctype: Some("text/plain; charset=utf-8"), body: text, allow: None, location: None })
        }
    }
}

async fn dispatch(st: Arc<State>, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req
        .headers()
        .get("host")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let path = pct_decode(&raw_path);
    let rkey = path.split('/').nth(1).filter(|s| !s.is_empty()).unwrap_or("root").to_string();
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };

    let result: Result<Resp, Fail> = match match_route(&method, &path) {
        Matched::Full(r) => handle(&st, r, &query, body).await,
        Matched::Partial(allow) => {
            let mut r = jresp(405, json!({"detail": "Method Not Allowed"}));
            r.allow = Some(allow.to_string());
            Ok(r)
        }
        Matched::None => {
            let alt = if path != "/" {
                Some(if let Some(s) = path.strip_suffix('/') { s.to_string() } else { format!("{}/", path) })
            } else {
                None
            };
            match alt {
                Some(a) if !matches!(match_route(&method, &a), Matched::None) => {
                    let mut loc = format!("http://{}{}", host, a);
                    if !query.is_empty() {
                        loc.push('?');
                        loc.push_str(&query);
                    }
                    Ok(Resp { status: 307, ctype: None, body: String::new(), allow: None, location: Some(loc) })
                }
                _ => Ok(jresp(404, json!({"detail": "Not Found"}))),
            }
        }
    };

    let resp = match result {
        Ok(r) => r,
        Err(Fail::PoolTimeout) => jresp(503, json!({"error": "database busy"})),
        Err(Fail::Cache) => jresp(500, json!({"error": "cache error"})),
        Err(Fail::Internal) => {
            let mut m = st.metrics.lock().unwrap();
            *m.errors.entry(rkey.clone()).or_insert(0) += 1;
            drop(m);
            jresp(500, json!({"error": "internal error"}))
        }
    };
    // unhandled exceptions are counted above only; everything else is recorded here
    if !(resp.status == 500 && resp.body == "{\"error\":\"internal error\"}") {
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        let mut m = st.metrics.lock().unwrap();
        if !m.lat.contains_key(&rkey) {
            m.order.push(rkey.clone());
        }
        let d = m.lat.entry(rkey.clone()).or_default();
        if d.len() >= 500 {
            d.pop_front();
        }
        d.push_back(ms);
        *m.count.entry(rkey.clone()).or_insert(0) += 1;
        if resp.status >= 500 {
            *m.errors.entry(rkey).or_insert(0) += 1;
        }
    }

    let mut out = Response::new(Full::new(Bytes::from(resp.body)));
    *out.status_mut() = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if let Some(ct) = resp.ctype {
        out.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(ct));
    }
    if let Some(a) = resp.allow {
        if let Ok(v) = HeaderValue::from_str(&a) {
            out.headers_mut().insert(ALLOW, v);
        }
    }
    if let Some(l) = resp.location {
        if let Ok(v) = HeaderValue::from_str(&l) {
            out.headers_mut().insert(LOCATION, v);
        }
    }
    out
}

fn env_or(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env_or("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env_or("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = env_or("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let st = Arc::new(State {
        db: Db {
            cfg,
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(Vec::new()),
            timeout: Duration::from_secs_f64(pool_timeout),
        },
        cache: Cache {
            client: redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("REDIS_URL invalid"),
            idle: Mutex::new(Vec::new()),
        },
        receipts: env_or("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });

    // psycopg pool opens min_size=1 connection at startup (non-blocking)
    {
        let st = st.clone();
        tokio::spawn(async move {
            if let Ok(Ok((client, conn))) =
                tokio::time::timeout(Duration::from_secs(2), st.db.cfg.connect(tokio_postgres::NoTls)).await
            {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                st.db.idle.lock().unwrap().push(client);
            }
        });
    }

    let addr = SocketAddr::from(([0, 0, 0, 0], 8000));
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    eprintln!("api started pool_max={}", pool_max);
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(x) => x,
            Err(_) => continue,
        };
        let st = st.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| {
                let st = st.clone();
                async move { Ok::<_, Infallible>(dispatch(st, req).await) }
            });
            let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
        });
    }
}
