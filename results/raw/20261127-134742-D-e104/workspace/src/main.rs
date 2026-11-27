use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, Method, Response, StatusCode, Uri};
use axum::Router;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::time::timeout;

// ---------- python-compatible formatting ----------
fn py_float(s: &str) -> String {
    let f: f64 = s.parse().unwrap_or(f64::NAN);
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let a = f.abs();
    if a >= 1e16 || a < 1e-4 {
        let e = format!("{:e}", f); // like 1.5e-5
        let (m, ex) = e.split_once('e').unwrap();
        let exn: i32 = ex.parse().unwrap();
        format!("{}e{}{:02}", m, if exn < 0 { '-' } else { '+' }, exn.abs())
    } else {
        let d = format!("{:?}", f);
        d
    }
}

fn py_num(s: &str) -> String {
    if s.contains(['.', 'e', 'E']) {
        py_float(s)
    } else if s == "-0" {
        "0".into()
    } else {
        s.to_string()
    }
}

fn dump_str(s: &str, out: &mut String) {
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
            c if (c as u32) < 0x20 || (c as u32) > 0x7e && (c as u32) != 0x7f => {
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

// json.dumps default (ensure_ascii, ", " and ": ")
fn py_dumps(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&py_num(&n.to_string())),
        Value::String(s) => dump_str(s, out),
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
                dump_str(k, out);
                out.push_str(": ");
                py_dumps(x, out);
            }
            out.push('}');
        }
    }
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
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => py_num(&n.to_string()),
        Value::String(s) => py_repr_str(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, x)| format!("{}: {}", py_repr_str(k), py_repr(x))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

// ---------- state ----------
#[derive(Default)]
struct RouteStats {
    name: String,
    lat: VecDeque<f64>,
    has_lat: bool,
    count: u64,
    errors: u64,
}

struct Pg {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct App {
    pg: Pg,
    redis_client: redis::Client,
    redis: tokio::sync::Mutex<Option<ConnectionManager>>,
    receipts: String,
    stats: Mutex<Vec<RouteStats>>,
    pool_max: usize,
}

enum Fail {
    Pool,
    Cache(String),
    Internal(String),
}

type Res = Result<Resp, Fail>;

struct Resp {
    status: u16,
    ctype: &'static str,
    body: Vec<u8>,
    allow: Option<&'static str>,
    location: Option<String>,
}

fn jresp(status: u16, v: Value) -> Resp {
    Resp { status, ctype: "application/json", body: v.to_string().into_bytes(), allow: None, location: None }
}

impl Pg {
    async fn get(&self) -> Result<(tokio::sync::OwnedSemaphorePermit, tokio_postgres::Client), Fail> {
        let deadline = Instant::now() + self.timeout;
        let permit = match timeout(self.timeout, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::Pool),
        };
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok((permit, c));
        }
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Fail::Pool);
            }
            let ct = remaining.min(Duration::from_secs(2));
            match timeout(ct, self.cfg.connect(tokio_postgres::NoTls)).await {
                Ok(Ok((client, conn))) => {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    return Ok((permit, client));
                }
                _ => {
                    tokio::time::sleep(Duration::from_millis(100).min(remaining)).await;
                }
            }
        }
    }
    fn put(&self, c: tokio_postgres::Client) {
        if !c.is_closed() {
            self.idle.lock().unwrap().push(c);
        }
    }
}

fn redis_fail(e: redis::RedisError) -> Fail {
    if e.is_io_error() || e.is_connection_refusal() || e.is_connection_dropped() || e.is_timeout() {
        Fail::Internal(e.to_string())
    } else {
        Fail::Cache(e.to_string())
    }
}

impl App {
    async fn rc(&self) -> Result<ConnectionManager, Fail> {
        let mut g = self.redis.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let cfg = redis::aio::ConnectionManagerConfig::new().set_number_of_retries(0);
        match ConnectionManager::new_with_config(self.redis_client.clone(), cfg).await {
            Ok(c) => {
                *g = Some(c.clone());
                Ok(c)
            }
            Err(e) => Err(redis_fail(e)),
        }
    }
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    let (neg, d) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let d = match d.split_once('.') {
        Some((a, b)) if !b.is_empty() && b.bytes().all(|c| c == b'0') => a,
        Some(_) => return None,
        None => d,
    };
    if d.is_empty() || !d.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let v: i128 = match d.parse() {
        Ok(v) => v,
        Err(_) => i128::MAX,
    };
    Some(if neg { -v } else { v })
}

fn query_get(q: &str, key: &str) -> Option<String> {
    let mut r = None;
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if dec(k) == key {
            r = Some(dec(v));
        }
    }
    r
}

fn dec(s: &str) -> String {
    let s = s.replace('+', " ");
    percent_encoding::percent_decode_str(&s).decode_utf8_lossy().into_owned()
}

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

const ROUTES: &[(&str, &str, R)] = &[
    ("GET", "/health", R::Health),
    ("GET", "/metrics", R::Metrics),
    ("GET", "/products", R::Products),
    ("GET", "/products/{}", R::Product),
    ("POST", "/cart/{}", R::CartPost),
    ("GET", "/cart/{}", R::CartGet),
    ("POST", "/orders", R::Orders),
    ("GET", "/orders/{}/receipt", R::Receipt),
];

fn pat_match(pat: &str, path: &str) -> Option<Vec<String>> {
    let ps: Vec<&str> = pat.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut caps = vec![];
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            caps.push(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(caps)
}

fn method_allow(m: &str) -> &'static str {
    if m == "GET" {
        "GET"
    } else {
        "POST"
    }
}

fn not_found() -> Resp {
    jresp(404, json!({"detail": "Not Found"}))
}

async fn dispatch(app: &Arc<App>, method: &str, path: &str, query: &str, host: &str, body: &[u8]) -> Res {
    let mut partial: Option<&'static str> = None;
    for (m, pat, r) in ROUTES {
        if let Some(caps) = pat_match(pat, path) {
            if *m == method {
                return handle(app, *r, caps, query, body).await;
            } else if partial.is_none() {
                partial = Some(method_allow(m));
            }
        }
    }
    if let Some(a) = partial {
        let mut r = jresp(405, json!({"detail": "Method Not Allowed"}));
        r.allow = Some(a);
        return Ok(r);
    }
    if path != "/" {
        let alt = if let Some(p) = path.strip_suffix('/') { p.to_string() } else { format!("{}/", path) };
        if ROUTES.iter().any(|(_, pat, _)| pat_match(pat, &alt).is_some()) {
            let enc = percent_encoding::utf8_percent_encode(&alt, percent_encoding::CONTROLS).to_string();
            let mut loc = format!("http://{}{}", host, enc);
            if !query.is_empty() {
                loc.push('?');
                loc.push_str(query);
            }
            return Ok(Resp { status: 307, ctype: "", body: vec![], allow: None, location: Some(loc) });
        }
    }
    Ok(not_found())
}

fn pg_err<E: std::fmt::Display>(e: E) -> Fail {
    Fail::Internal(e.to_string())
}

async fn handle(app: &Arc<App>, r: R, caps: Vec<String>, query: &str, body: &[u8]) -> Res {
    match r {
        R::Health => Ok(jresp(200, json!({"status": "ok"}))),
        R::Metrics => {
            let mut out = serde_json::Map::new();
            {
                let st = app.stats.lock().unwrap();
                for s in st.iter().filter(|s| s.has_lat) {
                    let mut v: Vec<f64> = s.lat.iter().cloned().collect();
                    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let n = v.len();
                    let r1 = |x: f64| (x * 10.0).round() / 10.0;
                    let i95 = ((n as f64 * 0.95) as i64 - 1).rem_euclid(n as i64) as usize;
                    out.insert(
                        s.name.clone(),
                        json!({"count": s.count, "errors": s.errors, "p50_ms": r1(v[n / 2]), "p95_ms": r1(v[i95])}),
                    );
                }
            }
            let q = async {
                let mut c = app.rc().await?;
                let a: i64 = c.llen("orders").await.map_err(redis_fail)?;
                let b: i64 = c.llen("orders:processing").await.map_err(redis_fail)?;
                let d: i64 = c.llen("orders:failed").await.map_err(redis_fail)?;
                Ok::<_, Fail>(json!({"orders_pending": a, "orders_processing": b, "orders_failed": d}))
            }
            .await;
            out.insert(
                "queue".into(),
                match q {
                    Ok(v) => v,
                    Err(Fail::Cache(e)) | Err(Fail::Internal(e)) => json!({"error": e}),
                    Err(Fail::Pool) => json!({"error": "pool"}),
                },
            );
            Ok(jresp(200, Value::Object(out)))
        }
        R::Products => {
            let cat = query_get(query, "category").unwrap_or_else(|| "cat-1".into());
            let (_p, c) = app.pg.get().await?;
            let rows = c
                .query(
                    "SELECT id::bigint AS i, name::text AS n, price::float8 AS p FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&cat],
                )
                .await;
            let rows = match rows {
                Ok(r) => {
                    app.pg.put(c);
                    r
                }
                Err(e) => return Err(pg_err(e)),
            };
            let arr: Vec<Value> = rows
                .iter()
                .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
                .collect();
            Ok(jresp(200, Value::Array(arr)))
        }
        R::Product => {
            let raw = &caps[0];
            let pid = match parse_pid(raw) {
                Some(p) => p,
                None => {
                    return Ok(jresp(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                        "msg": "Input should be a valid integer, unable to parse string as an integer",
                        "input": raw}]}),
                    ))
                }
            };
            let (_p, c) = app.pg.get().await?;
            let res: Result<Option<tokio_postgres::Row>, tokio_postgres::Error> = async {
                c.simple_query("SELECT pg_sleep(0.05)").await?;
                if pid < i64::MIN as i128 || pid > i64::MAX as i128 {
                    return Ok(None);
                }
                let id = pid as i64;
                c.query_opt("SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1", &[&id])
                    .await
            }
            .await;
            let row = match res {
                Ok(r) => {
                    app.pg.put(c);
                    r
                }
                Err(e) => return Err(pg_err(e)),
            };
            match row {
                None => Ok(jresp(404, json!({"detail": "Not Found"}))),
                Some(r) => Ok(jresp(
                    200,
                    json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
                )),
            }
        }
        R::CartPost => {
            let user = &caps[0];
            let b: Value = serde_json::from_slice(body).map_err(pg_err)?;
            let pidv = match &b {
                Value::Object(m) => m.get("product_id").ok_or_else(|| Fail::Internal("KeyError".into()))?,
                _ => return Err(Fail::Internal("TypeError".into())),
            };
            let field = py_str(pidv);
            let mut s = String::new();
            py_dumps(&b, &mut s);
            let mut c = app.rc().await?;
            let key = format!("cart:{}", user);
            let _: i64 = c.hset(&key, field, s).await.map_err(redis_fail)?;
            let _: i64 = c.expire(&key, 3600).await.map_err(redis_fail)?;
            Ok(jresp(200, json!({"ok": true})))
        }
        R::CartGet => {
            let mut c = app.rc().await?;
            let m: Vec<(String, String)> =
                c.hgetall(format!("cart:{}", caps[0])).await.map_err(redis_fail)?;
            let mut out = serde_json::Map::new();
            for (k, v) in m {
                let pv: Value = serde_json::from_str(&v).map_err(pg_err)?;
                out.insert(k, pv);
            }
            Ok(jresp(200, Value::Object(out)))
        }
        R::Orders => {
            let b: Value = serde_json::from_slice(body).map_err(pg_err)?;
            let m = match &b {
                Value::Object(m) => m,
                _ => return Err(Fail::Internal("TypeError".into())),
            };
            let uid = m.get("user_id").ok_or_else(|| Fail::Internal("KeyError".into()))?;
            let items = m.get("items").ok_or_else(|| Fail::Internal("KeyError".into()))?;
            let id = uuid::Uuid::new_v4().to_string();
            let mut order = serde_json::Map::new();
            order.insert("id".into(), Value::String(id.clone()));
            order.insert("user_id".into(), uid.clone());
            order.insert("items".into(), items.clone());
            let mut s = String::new();
            py_dumps(&Value::Object(order), &mut s);
            let mut c = app.rc().await?;
            let _: i64 = c.lpush("orders", s).await.map_err(redis_fail)?;
            Ok(jresp(202, json!({"id": id, "status": "queued"})))
        }
        R::Receipt => {
            let path = format!("{}/{}.txt", app.receipts.trim_end_matches('/'), caps[0]);
            let path = if app.receipts.ends_with('/') && app.receipts.len() == 1 { format!("/{}.txt", caps[0]) } else { path };
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(jresp(404, json!({"detail": "receipt not ready"})));
            }
            let data = tokio::fs::read(&path).await.map_err(pg_err)?;
            let s = String::from_utf8(data).map_err(pg_err)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Resp { status: 200, ctype: "text/plain; charset=utf-8", body: s.into_bytes(), allow: None, location: None })
        }
    }
}

async fn entry(State(app): State<Arc<App>>, method: Method, uri: Uri, headers: HeaderMap, body: axum::body::Bytes) -> Response<Body> {
    let path = dec_path(uri.path());
    let route = path.split('/').nth(1).filter(|s| !s.is_empty()).unwrap_or("root").to_string();
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost").to_string();
    let start = Instant::now();
    let res = dispatch(&app, method.as_str(), &path, uri.query().unwrap_or(""), &host, &body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (resp, counted) = match res {
        Ok(r) => (r, true),
        Err(Fail::Pool) => (jresp(503, json!({"error": "database busy"})), true),
        Err(Fail::Cache(e)) => {
            eprintln!("redis error: {}", e);
            (jresp(500, json!({"error": "cache error"})), true)
        }
        Err(Fail::Internal(e)) => {
            eprintln!("unhandled error: {}", e);
            (jresp(500, json!({"error": "internal error"})), false)
        }
    };
    {
        let mut st = app.stats.lock().unwrap();
        let idx = match st.iter().position(|s| s.name == route) {
            Some(i) => i,
            None => {
                st.push(RouteStats { name: route.clone(), ..Default::default() });
                st.len() - 1
            }
        };
        let s = &mut st[idx];
        if counted {
            if s.lat.len() >= 500 {
                s.lat.pop_front();
            }
            s.lat.push_back(ms);
            s.has_lat = true;
            s.count += 1;
        }
        if resp.status >= 500 {
            s.errors += 1;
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
    b.body(Body::from(resp.body)).unwrap()
}

fn dec_path(p: &str) -> String {
    percent_encoding::percent_decode_str(p).decode_utf8_lossy().into_owned()
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn healthcheck() -> ! {
    use std::io::{Read, Write};
    let ok = (|| {
        let mut s = std::net::TcpStream::connect_timeout(&"127.0.0.1:8000".parse().ok()?, Duration::from_secs(2)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
        s.write_all(b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n").ok()?;
        let mut buf = String::new();
        s.read_to_string(&mut buf).ok()?;
        Some(buf.starts_with("HTTP/1.1 200") || buf.starts_with("HTTP/1.0 200"))
    })()
    .unwrap_or(false);
    std::process::exit(if ok { 0 } else { 1 })
}

#[tokio::main]
async fn main() {
    let argv0 = std::env::args().next().unwrap_or_default();
    if argv0.rsplit('/').next() == Some("python") {
        healthcheck();
    }
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().unwrap_or(5432));
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let client = redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("redis url");
    let app = Arc::new(App {
        pg: Pg { cfg, sem: Arc::new(Semaphore::new(pool_max)), idle: Mutex::new(vec![]), timeout: Duration::from_secs_f64(pool_timeout) },
        redis_client: client,
        redis: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        stats: Mutex::new(vec![]),
        pool_max,
    });
    let _ = app.pool_max;
    // pool min_size=1: open one connection in the background at startup
    {
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(Ok((client, conn))) = timeout(Duration::from_secs(2), app.pg.cfg.connect(tokio_postgres::NoTls)).await {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    app.pg.idle.lock().unwrap().push(client);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
    }
    let router = Router::new()
        .fallback(entry)
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(app);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
