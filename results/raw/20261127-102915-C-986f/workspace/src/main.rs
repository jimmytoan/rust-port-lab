use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderValue, Method, Request, Response, StatusCode},
    Router,
};
use redis::aio::MultiplexedConnection;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

enum Out {
    Resp(StatusCode, &'static str, String, Vec<(&'static str, String)>),
    Unhandled,
}

fn jr(status: u16, v: Value) -> Out {
    Out::Resp(StatusCode::from_u16(status).unwrap(), "application/json", v.to_string(), vec![])
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

// ---- DB pool ---------------------------------------------------------------
struct Pool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
    timeout: Duration,
}

struct Conn {
    client: Option<tokio_postgres::Client>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Pool {
    async fn connect(&self) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
        let (client, conn) = self.cfg.connect(tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(client)
    }
    async fn get(&self, pool: &Arc<Pool>) -> Option<Conn> {
        let _ = pool;
        let deadline = Instant::now() + self.timeout;
        let permit = tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned())
            .await
            .ok()?
            .ok()?;
        let idle = self.idle.lock().unwrap().pop();
        if let Some(c) = idle {
            return Some(Conn { client: Some(c), _permit: permit });
        }
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            match tokio::time::timeout(left, self.connect()).await {
                Ok(Ok(c)) => return Some(Conn { client: Some(c), _permit: permit }),
                Ok(Err(_)) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    tokio::time::sleep(left.min(Duration::from_millis(100))).await;
                }
                Err(_) => return None,
            }
        }
    }
    fn put(&self, mut c: Conn) {
        if let Some(cl) = c.client.take() {
            if !cl.is_closed() {
                self.idle.lock().unwrap().push(cl);
            }
        }
    }
}

struct State {
    pool: Arc<Pool>,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

impl State {
    async fn rc(&self) -> Result<MultiplexedConnection, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = self.redis.get_multiplexed_async_connection().await?;
        *g = Some(c.clone());
        Ok(c)
    }
    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, redis::RedisError> {
        let mut c = self.rc().await?;
        let r = cmd.query_async::<T>(&mut c).await;
        if let Err(e) = &r {
            if e.code().is_none() {
                *self.rconn.lock().await = None;
            }
        }
        r
    }
}

fn redis_out(e: redis::RedisError) -> Out {
    if e.code().is_some() {
        jr(500, json!({"error": "cache error"}))
    } else {
        Out::Unhandled
    }
}

// ---- python-ish helpers ------------------------------------------------------
fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => {
            if let Some(f) = n.as_f64().filter(|_| n.is_f64()) {
                if f.is_finite() && f.abs() >= 1e16 {
                    let s = format!("{:e}", f);
                    let (m, e) = s.split_once('e').unwrap();
                    let ev: i32 = e.parse().unwrap_or(0);
                    return format!("{}e{}{:02}", m, if ev < 0 { "-" } else { "+" }, ev.abs());
                }
            }
            n.to_string()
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
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{}: {}", py_repr(&Value::String(k.clone())), py_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

// Python's json.dumps defaults: ensure_ascii, ", " and ": " separators.
fn py_dumps(v: &Value, out: &mut String) {
    match v {
        Value::String(s) => {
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
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                py_dumps(x, out);
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                py_dumps(&Value::String(k.clone()), out);
                out.push_str(": ");
                py_dumps(x, out);
            }
            out.push('}');
        }
        o => out.push_str(&o.to_string()),
    }
}

fn dumps(v: &Value) -> String {
    let mut s = String::new();
    py_dumps(v, &mut s);
    s
}

enum PidParse {
    Ok(Option<i64>), // None = out of i64 range
    Err(Value),
}

fn parse_pid(raw: &str) -> PidParse {
    let t = raw.trim();
    let (sign, digits) = match t.as_bytes().first() {
        Some(b'+') => ("", &t[1..]),
        Some(b'-') => ("-", &t[1..]),
        _ => ("", t),
    };
    let isdig = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mk_err = |typ: &str, msg: &str| {
        PidParse::Err(json!({"detail": [{"type": typ, "loc": ["path", "pid"], "msg": msg, "input": raw}]}))
    };
    if isdig(digits) {
        return PidParse::Ok(format!("{}{}", sign, digits).parse::<i64>().ok());
    }
    if let Some((i, f)) = digits.split_once('.') {
        if isdig(i) && (f.is_empty() || isdig(f)) {
            if f.bytes().all(|b| b == b'0') {
                return PidParse::Ok(format!("{}{}", sign, i).parse::<i64>().ok());
            }
            return mk_err("int_from_float", "Input should be a valid integer, got a number with a fractional part");
        }
    }
    mk_err("int_parsing", "Input should be a valid integer, unable to parse string as an integer")
}

// ---- routing -----------------------------------------------------------------
#[derive(PartialEq, Clone, Copy)]
enum R {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrdersPost,
    Receipt,
}

fn match_routes(path: &str) -> Vec<(R, &'static str, Vec<String>)> {
    let segs: Vec<&str> = path.split('/').collect();
    let mut v = vec![];
    if segs.len() < 2 || !segs[0].is_empty() {
        return v;
    }
    let rest = &segs[1..];
    let ne = |s: &&str| !s.is_empty();
    match rest {
        ["health"] => v.push((R::Health, "GET", vec![])),
        ["metrics"] => v.push((R::Metrics, "GET", vec![])),
        ["products"] => v.push((R::Products, "GET", vec![])),
        ["products", p] if ne(p) => v.push((R::Product, "GET", vec![p.to_string()])),
        ["cart", u] if ne(u) => {
            v.push((R::CartPost, "POST", vec![u.to_string()]));
            v.push((R::CartGet, "GET", vec![u.to_string()]));
        }
        ["orders"] => v.push((R::OrdersPost, "POST", vec![])),
        ["orders", o, "receipt"] if ne(o) => v.push((R::Receipt, "GET", vec![o.to_string()])),
        _ => {}
    }
    v
}

async fn route(st: &Arc<State>, method: &Method, path: &str, query: &str, host: &str, body: &[u8]) -> Out {
    let ms = match_routes(path);
    let found = ms.iter().find(|m| m.1 == method.as_str());
    let (r, params) = match found {
        Some(m) => (m.0, m.2.clone()),
        None => {
            if let Some(m) = ms.first() {
                return Out::Resp(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "application/json",
                    json!({"detail": "Method Not Allowed"}).to_string(),
                    vec![("allow", m.1.to_string())],
                );
            }
            if path.len() > 1 && path.ends_with('/') {
                let alt = &path[..path.len() - 1];
                if !match_routes(alt).is_empty() {
                    let q = if query.is_empty() { String::new() } else { format!("?{}", query) };
                    return Out::Resp(
                        StatusCode::TEMPORARY_REDIRECT,
                        "",
                        String::new(),
                        vec![("location", format!("http://{}{}{}", host, alt, q))],
                    );
                }
            }
            return jr(404, json!({"detail": "Not Found"}));
        }
    };
    match r {
        R::Health => jr(200, json!({"status": "ok"})),
        R::Metrics => metrics(st).await,
        R::Products => {
            let mut cat = "cat-1".to_string();
            for (k, v) in form_urlencoded::parse(query.as_bytes()) {
                if k == "category" {
                    cat = v.into_owned();
                }
            }
            let Some(mut c) = st.pool.get(&st.pool).await else { return busy() };
            let res = c
                .client
                .as_ref()
                .unwrap()
                .query(
                    "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
                    &[&cat],
                )
                .await;
            let _ = &mut c;
            st.pool.put(c);
            match res {
                Ok(rows) => {
                    let arr: Vec<Value> = rows
                        .iter()
                        .map(|r| {
                            json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)})
                        })
                        .collect();
                    jr(200, Value::Array(arr))
                }
                Err(_) => Out::Unhandled,
            }
        }
        R::Product => {
            let pid = match parse_pid(&params[0]) {
                PidParse::Err(v) => return jr(422, v),
                PidParse::Ok(p) => p,
            };
            let Some(c) = st.pool.get(&st.pool).await else { return busy() };
            let cl = c.client.as_ref().unwrap();
            let res: Result<Option<tokio_postgres::Row>, tokio_postgres::Error> = async {
                cl.query("SELECT pg_sleep(0.05)", &[]).await?;
                match pid {
                    Some(p) => cl
                        .query_opt(
                            "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8",
                            &[&p],
                        )
                        .await,
                    None => Ok(None),
                }
            }
            .await;
            st.pool.put(c);
            match res {
                Ok(Some(r)) => jr(
                    200,
                    json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
                ),
                Ok(None) => jr(404, json!({"detail": "Not Found"})),
                Err(_) => Out::Unhandled,
            }
        }
        R::CartPost => {
            let Ok(Value::Object(b)) = serde_json::from_slice::<Value>(body) else { return Out::Unhandled };
            let Some(pidv) = b.get("product_id") else { return Out::Unhandled };
            let key = format!("cart:{}", params[0]);
            let mut cmd = redis::cmd("HSET");
            cmd.arg(&key).arg(py_str(pidv)).arg(dumps(&Value::Object(b.clone())));
            if let Err(e) = st.rcmd::<i64>(cmd).await {
                return redis_out(e);
            }
            let mut cmd = redis::cmd("EXPIRE");
            cmd.arg(&key).arg(3600);
            if let Err(e) = st.rcmd::<i64>(cmd).await {
                return redis_out(e);
            }
            jr(200, json!({"ok": true}))
        }
        R::CartGet => {
            let mut cmd = redis::cmd("HGETALL");
            cmd.arg(format!("cart:{}", params[0]));
            match st.rcmd::<Vec<(String, String)>>(cmd).await {
                Err(e) => redis_out(e),
                Ok(items) => {
                    let mut m = Map::new();
                    for (k, v) in items {
                        match serde_json::from_str::<Value>(&v) {
                            Ok(x) => {
                                m.insert(k, x);
                            }
                            Err(_) => return Out::Unhandled,
                        }
                    }
                    jr(200, Value::Object(m))
                }
            }
        }
        R::OrdersPost => {
            let Ok(Value::Object(b)) = serde_json::from_slice::<Value>(body) else { return Out::Unhandled };
            let (Some(u), Some(items)) = (b.get("user_id"), b.get("items")) else { return Out::Unhandled };
            let id = uuid::Uuid::new_v4().to_string();
            let mut o = Map::new();
            o.insert("id".into(), Value::String(id.clone()));
            o.insert("user_id".into(), u.clone());
            o.insert("items".into(), items.clone());
            let mut cmd = redis::cmd("LPUSH");
            cmd.arg("orders").arg(dumps(&Value::Object(o)));
            if let Err(e) = st.rcmd::<i64>(cmd).await {
                return redis_out(e);
            }
            jr(202, json!({"id": id, "status": "queued"}))
        }
        R::Receipt => {
            let path = format!("{}/{}.txt", st.receipts.trim_end_matches('/'), params[0]);
            let path = if st.receipts.ends_with('/') && st.receipts.len() == 1 { format!("/{}.txt", params[0]) } else { path };
            if params[0].contains('\0') || std::fs::metadata(&path).is_err() {
                return jr(404, json!({"detail": "receipt not ready"}));
            }
            match std::fs::read(&path).ok().and_then(|b| String::from_utf8(b).ok()) {
                Some(s) => Out::Resp(
                    StatusCode::OK,
                    "text/plain; charset=utf-8",
                    s.replace("\r\n", "\n").replace('\r', "\n"),
                    vec![],
                ),
                None => Out::Unhandled,
            }
        }
    }
}

fn busy() -> Out {
    jr(503, json!({"error": "database busy"}))
}

async fn metrics(st: &Arc<State>) -> Out {
    let mut out = Map::new();
    {
        let m = st.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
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
                json!({"count": m.count.get(route).copied().unwrap_or(0), "errors": m.errors.get(route).copied().unwrap_or(0), "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let mut q = Map::new();
    let mut err = None;
    for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        let mut c = redis::cmd("LLEN");
        c.arg(key);
        match st.rcmd::<i64>(c).await {
            Ok(n) => {
                q.insert(k.into(), json!(n));
            }
            Err(e) => {
                err = Some(e.to_string());
                break;
            }
        }
    }
    out.insert("queue".into(), match err {
        Some(e) => json!({"error": e}),
        None => Value::Object(q),
    });
    jr(200, Value::Object(out))
}

async fn handle(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let raw_path = parts.uri.path();
    let path = percent_encoding::percent_decode_str(raw_path).decode_utf8_lossy().into_owned();
    let query = parts.uri.query().unwrap_or("").to_string();
    let host = parts
        .headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    let routek = path.split('/').nth(1).filter(|s| !s.is_empty()).unwrap_or("root").to_string();
    let start = Instant::now();
    let out = route(&st, &parts.method, &path, &query, &host, &bytes).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (status, ct, text, hdrs) = match out {
        Out::Resp(s, c, t, h) => {
            let mut m = st.metrics.lock().unwrap();
            let d = m.lat.entry(routek.clone()).or_default();
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(routek.clone()).or_default() += 1;
            if s.as_u16() >= 500 {
                *m.errors.entry(routek).or_default() += 1;
            }
            (s, c, t, h)
        }
        Out::Unhandled => {
            *st.metrics.lock().unwrap().errors.entry(routek).or_default() += 1;
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "application/json",
                json!({"error": "internal error"}).to_string(),
                vec![],
            )
        }
    };
    let mut b = Response::builder().status(status);
    if !ct.is_empty() {
        b = b.header(header::CONTENT_TYPE, ct);
    }
    for (k, v) in hdrs {
        if let Ok(hv) = HeaderValue::from_str(&v) {
            b = b.header(k, hv);
        }
    }
    b.body(Body::from(text)).unwrap()
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"))
        .port(env("DB_PORT", "5432").parse().unwrap_or(5432))
        .dbname(&std::env::var("DB_NAME").expect("DB_NAME"))
        .user(&std::env::var("DB_USER").expect("DB_USER"))
        .password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"))
        .connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pool = Arc::new(Pool {
        sem: Arc::new(Semaphore::new(max)),
        idle: Mutex::new(vec![]),
        cfg,
        timeout: Duration::from_secs_f64(timeout),
    });
    {
        let p = pool.clone();
        tokio::spawn(async move {
            if let Ok(c) = p.connect().await {
                p.idle.lock().unwrap().push(c);
            }
        });
    }
    let st = Arc::new(State {
        pool,
        redis: redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("redis url"),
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
