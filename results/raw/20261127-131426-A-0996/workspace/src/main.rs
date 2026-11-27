use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use percent_encoding::percent_decode_str;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------- logging
fn level_rank(l: &str) -> u8 {
    match l.to_uppercase().as_str() {
        "DEBUG" => 10,
        "INFO" => 20,
        "WARNING" | "WARN" => 30,
        "ERROR" => 40,
        "CRITICAL" => 50,
        _ => 20,
    }
}
static LOG_MIN: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
fn log(level: &str, msg: &str) {
    let min = *LOG_MIN.get_or_init(|| level_rank(&std::env::var("LOG_LEVEL").unwrap_or("INFO".into())));
    if level_rank(level) < min {
        return;
    }
    let now = chrono::Local::now();
    eprintln!("{},{:03} {} api {}", now.format("%Y-%m-%d %H:%M:%S"), now.timestamp_subsec_millis(), level, msg);
}

// ---------------------------------------------------------------- python-ish json
fn py_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let e = format!("{:e}", f); // d.ddde[-]x
    let (mant, exp) = e.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    if (-4..16).contains(&exp) {
        let s = format!("{}", f);
        if s.contains('.') { s } else { format!("{}.0", s) }
    } else {
        let sign = if exp < 0 { "-" } else { "+" };
        format!("{}e{}{:02}", mant, sign, exp.abs())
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
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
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

fn py_dumps(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if n.is_f64() {
                out.push_str(&py_float(n.as_f64().unwrap()))
            } else {
                out.push_str(&n.to_string())
            }
        }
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

fn dumps(v: &Value) -> String {
    let mut s = String::new();
    py_dumps(v, &mut s);
    s
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if n.is_f64() { py_float(n.as_f64().unwrap()) } else { n.to_string() }
        }
        other => dumps(other),
    }
}

// ---------------------------------------------------------------- state
#[derive(Default)]
struct Metrics {
    lat: Vec<(String, VecDeque<f64>)>,
    count: std::collections::HashMap<String, u64>,
    errors: std::collections::HashMap<String, u64>,
}

struct State {
    pool: Pool,
    rds: ConnectionManager,
    pool_max: usize,
    pool_timeout: Duration,
    receipts: String,
    m: Mutex<Metrics>,
}

enum Fail {
    PoolTimeout,
    Redis(redis::RedisError),
    Other(String),
}
impl From<redis::RedisError> for Fail {
    fn from(e: redis::RedisError) -> Self {
        Fail::Redis(e)
    }
}

struct Out {
    status: u16,
    ctype: &'static str,
    body: String,
    allow: Option<&'static str>,
    location: Option<String>,
}
fn jresp(status: u16, v: Value) -> Out {
    Out { status, ctype: "application/json", body: v.to_string(), allow: None, location: None }
}
fn detail(status: u16, d: &str) -> Out {
    jresp(status, json!({ "detail": d }))
}

type R = Result<Out, Fail>;

async fn conn(st: &State) -> Result<deadpool_postgres::Object, Fail> {
    let fut = async {
        loop {
            match st.pool.get().await {
                Ok(c) => return c,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    };
    tokio::time::timeout(st.pool_timeout, fut).await.map_err(|_| Fail::PoolTimeout)
}

fn other<E: std::fmt::Display>(e: E) -> Fail {
    Fail::Other(e.to_string())
}

fn parse_body(b: &[u8]) -> Result<Value, Fail> {
    serde_json::from_slice(b).map_err(other)
}
fn key<'a>(v: &'a Value, k: &str) -> Result<&'a Value, Fail> {
    match v {
        Value::Object(m) => m.get(k).ok_or_else(|| Fail::Other(format!("KeyError: '{}'", k))),
        _ => Err(Fail::Other("TypeError: body is not a mapping".into())),
    }
}

// ---------------------------------------------------------------- handlers
async fn metrics(st: &State) -> R {
    let mut out = Map::new();
    {
        let m = st.m.lock().unwrap();
        for (route, samples) in &m.lat {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| json!((x * 10.0).round() / 10.0);
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let mut i = (s.len() as f64 * 0.95) as i64 - 1;
                if i < 0 {
                    i += s.len() as i64;
                }
                (r1(s[s.len() / 2]), r1(s[i as usize]))
            };
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0),
                       "errors": m.errors.get(route).copied().unwrap_or(0),
                       "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let mut r = st.rds.clone();
    let q: Result<(i64, i64, i64), redis::RedisError> = async {
        let a: i64 = r.llen("orders").await?;
        let b: i64 = r.llen("orders:processing").await?;
        let c: i64 = r.llen("orders:failed").await?;
        Ok((a, b, c))
    }
    .await;
    out.insert(
        "queue".into(),
        match q {
            Ok((a, b, c)) => json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}),
            Err(e) => json!({"error": e.to_string()}),
        },
    );
    Ok(jresp(200, Value::Object(out)))
}

async fn products(st: &State, query: &str) -> R {
    let mut category = "cat-1".to_string();
    for (k, v) in parse_query(query) {
        if k == "category" {
            category = v;
        }
    }
    let c = conn(st).await?;
    let rows = c
        .query(
            "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category],
        )
        .await
        .map_err(other)?;
    let mut arr = Vec::new();
    for r in rows {
        let id: i64 = r.get(0);
        let name: Option<String> = r.get(1);
        let price: Option<f64> = r.get(2);
        arr.push(json!({"id": id, "name": name, "price": price}));
    }
    Ok(jresp(200, Value::Array(arr)))
}

async fn product(st: &State, pid: &str) -> R {
    let t = pid.trim();
    let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        return Ok(jresp(
            422,
            json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
              "msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}),
        ));
    }
    let id: Option<i64> = t.parse().ok();
    let c = conn(st).await?;
    c.execute("SELECT pg_sleep(0.05)", &[]).await.map_err(other)?;
    let row = match id {
        Some(id) => c
            .query_opt(
                "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::bigint",
                &[&id],
            )
            .await
            .map_err(other)?,
        None => None,
    };
    drop(c);
    match row {
        None => Ok(detail(404, "Not Found")),
        Some(r) => {
            let id: i64 = r.get(0);
            let name: Option<String> = r.get(1);
            let price: Option<f64> = r.get(2);
            let cat: Option<String> = r.get(3);
            Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
    }
}

async fn add_to_cart(st: &State, user: &str, body: &[u8]) -> R {
    let body = parse_body(body)?;
    let pid = py_str(key(&body, "product_id")?);
    let dumped = dumps(&body);
    let k = format!("cart:{}", user);
    let mut r = st.rds.clone();
    let _: i64 = r.hset(&k, pid, dumped).await?;
    let _: i64 = r.expire(&k, 3600).await?;
    Ok(jresp(200, json!({"ok": true})))
}

async fn get_cart(st: &State, user: &str) -> R {
    let mut r = st.rds.clone();
    let h: Vec<(String, String)> = r.hgetall(format!("cart:{}", user)).await?;
    let mut m = Map::new();
    for (k, v) in h {
        m.insert(k, serde_json::from_str::<Value>(&v).map_err(other)?);
    }
    Ok(jresp(200, Value::Object(m)))
}

async fn create_order(st: &State, body: &[u8]) -> R {
    let body = parse_body(body)?;
    let id = uuid::Uuid::new_v4().to_string();
    let mut o = Map::new();
    o.insert("id".into(), json!(id));
    o.insert("user_id".into(), key(&body, "user_id")?.clone());
    o.insert("items".into(), key(&body, "items")?.clone());
    let mut r = st.rds.clone();
    let _: i64 = r.lpush("orders", dumps(&Value::Object(o))).await?;
    Ok(jresp(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(st: &State, oid: &str) -> R {
    let path = std::path::Path::new(&st.receipts).join(format!("{}.txt", oid));
    if !path.exists() {
        return Ok(detail(404, "receipt not ready"));
    }
    let bytes = tokio::fs::read(&path).await.map_err(other)?;
    let s = String::from_utf8(bytes).map_err(other)?;
    Ok(Out { status: 200, ctype: "text/plain; charset=utf-8", body: s, allow: None, location: None })
}

// ---------------------------------------------------------------- routing
fn parse_query(q: &str) -> Vec<(String, String)> {
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().to_string();
            (dec(k), dec(v))
        })
        .collect()
}

#[derive(PartialEq, Clone, Copy)]
enum Rt {
    Health,
    Metrics,
    Products,
    Product,
    CartGet,
    CartPost,
    Orders,
    Receipt,
}

fn match_path(path: &str) -> Option<(Vec<Rt>, Vec<String>)> {
    let segs: Vec<&str> = path.split('/').collect();
    if segs.first() != Some(&"") {
        return None;
    }
    let s = &segs[1..];
    let one = |x: &str| !x.is_empty();
    match s {
        ["health"] => Some((vec![Rt::Health], vec![])),
        ["metrics"] => Some((vec![Rt::Metrics], vec![])),
        ["products"] => Some((vec![Rt::Products], vec![])),
        ["products", p] if one(p) => Some((vec![Rt::Product], vec![p.to_string()])),
        ["cart", u] if one(u) => Some((vec![Rt::CartGet, Rt::CartPost], vec![u.to_string()])),
        ["orders"] => Some((vec![Rt::Orders], vec![])),
        ["orders", o, "receipt"] if one(o) => Some((vec![Rt::Receipt], vec![o.to_string()])),
        _ => None,
    }
}

async fn route(st: &State, method: &Method, path: &str, query: &str, host: &str, body: &[u8]) -> R {
    let (rts, args) = match match_path(path) {
        Some(x) => x,
        None => {
            // starlette redirect_slashes
            let alt = if path.ends_with('/') { path.trim_end_matches('/').to_string() } else { format!("{}/", path) };
            if !alt.is_empty() && match_path(&alt).is_some() {
                let mut loc = format!("http://{}{}", host, alt);
                if !query.is_empty() {
                    loc.push('?');
                    loc.push_str(query);
                }
                return Ok(Out { status: 307, ctype: "text/plain; charset=utf-8", body: String::new(), allow: None, location: Some(loc) });
            }
            return Ok(detail(404, "Not Found"));
        }
    };
    let want = match (method.as_str(), rts[0]) {
        ("GET", Rt::Health) => Some(Rt::Health),
        ("GET", Rt::Metrics) => Some(Rt::Metrics),
        ("GET", Rt::Products) => Some(Rt::Products),
        ("GET", Rt::Product) => Some(Rt::Product),
        ("GET", Rt::CartGet) => Some(Rt::CartGet),
        ("POST", Rt::CartGet) => Some(Rt::CartPost),
        ("POST", Rt::Orders) => Some(Rt::Orders),
        ("GET", Rt::Receipt) => Some(Rt::Receipt),
        _ => None,
    };
    let Some(want) = want else {
        let allow = match rts[0] {
            Rt::CartGet => "GET, POST",
            Rt::Orders => "POST",
            _ => "GET",
        };
        let mut o = detail(405, "Method Not Allowed");
        o.allow = Some(allow);
        return Ok(o);
    };
    match want {
        Rt::Health => Ok(jresp(200, json!({"status": "ok"}))),
        Rt::Metrics => metrics(st).await,
        Rt::Products => products(st, query).await,
        Rt::Product => product(st, &args[0]).await,
        Rt::CartGet => get_cart(st, &args[0]).await,
        Rt::CartPost => add_to_cart(st, &args[0], body).await,
        Rt::Orders => create_order(st, body).await,
        Rt::Receipt => receipt(st, &args[0]).await,
    }
}

async fn handle(st: Arc<State>, req: Request<Body>) -> Response {
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req.headers().get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost").to_string();
    let body = to_bytes(req.into_body(), usize::MAX).await.unwrap_or_default();
    let path = percent_decode_str(&raw_path).decode_utf8_lossy().to_string();
    let rname = path.split('/').nth(1).map(|s| s.to_string()).unwrap_or_default();
    let rname = if rname.is_empty() { "root".to_string() } else { rname };

    let start = Instant::now();
    let res = route(&st, &method, &path, &query, &host, &body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;

    let out = match res {
        Ok(o) => o,
        Err(Fail::PoolTimeout) => {
            log("ERROR", &format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", st.pool_timeout.as_secs_f64(), st.pool_max));
            jresp(503, json!({"error": "database busy"}))
        }
        Err(Fail::Redis(e)) if e.code().is_some() => {
            log("ERROR", &format!("redis error: {}", e));
            jresp(500, json!({"error": "cache error"}))
        }
        Err(Fail::Redis(e)) => return unhandled(&st, &rname, &e.to_string()),
        Err(Fail::Other(e)) => return unhandled(&st, &rname, &e),
    };
    {
        let mut m = st.m.lock().unwrap();
        if let Some(e) = m.lat.iter_mut().find(|(k, _)| *k == rname) {
            if e.1.len() >= 500 {
                e.1.pop_front();
            }
            e.1.push_back(ms);
        } else {
            m.lat.push((rname.clone(), VecDeque::from([ms])));
        }
        *m.count.entry(rname.clone()).or_default() += 1;
        if out.status >= 500 {
            *m.errors.entry(rname.clone()).or_default() += 1;
        }
    }
    log("INFO", &format!("{} {} {} {:.0}ms", method, path, out.status, ms));
    let mut b = Response::builder()
        .status(StatusCode::from_u16(out.status).unwrap())
        .header(header::CONTENT_TYPE, out.ctype)
        .header(header::CONTENT_LENGTH, out.body.len());
    if let Some(a) = out.allow {
        b = b.header(header::ALLOW, a);
    }
    if let Some(l) = out.location {
        if let Ok(v) = HeaderValue::from_str(&l) {
            b = b.header(header::LOCATION, v);
        }
    }
    b.body(Body::from(out.body)).unwrap()
}

fn unhandled(st: &State, rname: &str, e: &str) -> Response {
    *st.m.lock().unwrap().errors.entry(rname.to_string()).or_default() += 1;
    log("ERROR", &format!("unhandled error: {}", e));
    let body = json!({"error": "internal error"}).to_string();
    Response::builder()
        .status(500)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, body.len())
        .body(Body::from(body))
        .unwrap()
}

fn healthcheck() -> ! {
    use std::io::{Read, Write};
    let ok = (|| -> Option<bool> {
        let mut s = std::net::TcpStream::connect_timeout(&"127.0.0.1:8000".parse().ok()?, Duration::from_secs(2)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
        s.write_all(b"GET /health HTTP/1.0\r\nHost: localhost:8000\r\n\r\n").ok()?;
        let mut buf = String::new();
        let _ = s.read_to_string(&mut buf);
        Some(buf.starts_with("HTTP/1.1 2") || buf.starts_with("HTTP/1.0 2"))
    })()
    .unwrap_or(false);
    std::process::exit(if ok { 0 } else { 1 })
}

#[tokio::main]
async fn main() {
    if let Some(a0) = std::env::args().next() {
        if a0.rsplit('/').next().map(|n| n.starts_with("python")).unwrap_or(false) {
            healthcheck();
        }
    }
    let env = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k));
    let envd = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());

    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST"))
        .port(envd("DB_PORT", "5432").parse().expect("DB_PORT"))
        .dbname(&env("DB_NAME"))
        .user(&env("DB_USER"))
        .password(env("DB_PASSWORD"))
        .connect_timeout(Duration::from_secs(2));
    let mgr = Manager::from_config(cfg, tokio_postgres::NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
    let pool_max: usize = envd("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let pool_timeout: f64 = envd("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pool = Pool::builder(mgr).max_size(pool_max).build().expect("pool");

    let client = redis::Client::open(env("REDIS_URL")).expect("redis url");
    let rds = loop {
        match ConnectionManager::new(client.clone()).await {
            Ok(c) => break c,
            Err(e) => {
                log("ERROR", &format!("redis connect failed: {}", e));
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };

    let st = Arc::new(State {
        pool,
        rds,
        pool_max,
        pool_timeout: Duration::from_secs_f64(pool_timeout),
        receipts: envd("RECEIPTS_DIR", "/data/receipts"),
        m: Mutex::new(Metrics::default()),
    });
    log("INFO", &format!("api started pool_max={} db_host={}", pool_max, env("DB_HOST")));
    let app = Router::new().fallback(move |req: Request<Body>| handle(st.clone(), req));
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
