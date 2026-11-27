use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, ALLOW, CONTENT_TYPE, HOST, LOCATION};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode;
use redis::aio::MultiplexedConnection;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

// ---------------------------------------------------------------- errors
enum Fail {
    PoolTimeout,
    CacheError,   // redis ResponseError
    Internal,     // any other exception
    Http(StatusCode, Value, Option<&'static str>), // handled response (HTTPException etc.)
}

type Res = Result<Resp, Fail>;

struct Resp {
    status: StatusCode,
    ctype: &'static str,
    body: String,
    allow: Option<&'static str>,
    location: Option<String>,
}

fn jresp(status: u16, v: Value) -> Resp {
    Resp {
        status: StatusCode::from_u16(status).unwrap(),
        ctype: "application/json",
        body: v.to_string(),
        allow: None,
        location: None,
    }
}

// ---------------------------------------------------------------- postgres pool
struct Pool {
    dsn: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

struct Conn {
    client: Option<tokio_postgres::Client>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    pool: Arc<Pool>,
}

impl Conn {
    fn ok(mut self) {
        if let Some(c) = self.client.take() {
            self.pool.idle.lock().unwrap().push(c);
        }
    }
    fn c(&self) -> &tokio_postgres::Client {
        self.client.as_ref().unwrap()
    }
}

async fn connect(cfg: &tokio_postgres::Config) -> Option<tokio_postgres::Client> {
    match cfg.connect(tokio_postgres::NoTls).await {
        Ok((client, conn)) => {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Some(client)
        }
        Err(_) => None,
    }
}

impl Pool {
    async fn get(self: &Arc<Self>) -> Result<Conn, Fail> {
        let this = self.clone();
        let fut = async move {
            let permit = this.sem.clone().acquire_owned().await.unwrap();
            loop {
                let cached = this.idle.lock().unwrap().pop();
                let client = match cached {
                    Some(c) => c,
                    None => match connect(&this.dsn).await {
                        Some(c) => c,
                        None => {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    },
                };
                return Conn { client: Some(client), _permit: permit, pool: this.clone() };
            }
        };
        match tokio::time::timeout(self.timeout, fut).await {
            Ok(c) => Ok(c),
            Err(_) => Err(Fail::PoolTimeout),
        }
    }
}

// ---------------------------------------------------------------- redis
struct Rds {
    client: redis::Client,
    conn: tokio::sync::Mutex<Option<MultiplexedConnection>>,
}

impl Rds {
    async fn run<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, Fail> {
        let mut conn = {
            let mut g = self.conn.lock().await;
            if g.is_none() {
                match self.client.get_multiplexed_tokio_connection().await {
                    Ok(c) => *g = Some(c),
                    Err(e) => return Err(classify(&e)),
                }
            }
            g.as_ref().unwrap().clone()
        };
        match cmd.query_async::<T>(&mut conn).await {
            Ok(v) => Ok(v),
            Err(e) => {
                let f = classify(&e);
                if matches!(f, Fail::Internal) {
                    *self.conn.lock().await = None;
                }
                Err(f)
            }
        }
    }
}

fn classify(e: &redis::RedisError) -> Fail {
    if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.is_timeout() {
        return Fail::Internal;
    }
    if e.code().is_some() {
        Fail::CacheError
    } else {
        Fail::Internal
    }
}

// ---------------------------------------------------------------- state
#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    pool: Arc<Pool>,
    rds: Rds,
    receipts: String,
    metrics: Mutex<Metrics>,
}

// ---------------------------------------------------------------- helpers
fn decode(s: &str) -> String {
    percent_decode(s.as_bytes()).decode_utf8_lossy().into_owned()
}

fn parse_query(q: &str) -> Vec<(String, String)> {
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (decode(&k.replace('+', " ")), decode(&v.replace('+', " ")))
        })
        .collect()
}

fn py_float(f: f64) -> String {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e16 {
        format!("{:.1}", f)
    } else {
        format!("{}", f)
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => {
            if let Some(f) = n.as_f64().filter(|_| n.is_f64()) {
                py_float(f)
            } else {
                n.to_string()
            }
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

fn parse_body(b: &[u8]) -> Result<Value, Fail> {
    serde_json::from_slice::<Value>(b).map_err(|_| Fail::Internal)
}

fn not_found() -> Fail {
    Fail::Http(StatusCode::NOT_FOUND, json!({"detail": "Not Found"}), None)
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
    OrderPost,
    Receipt,
}

const ROUTES: [(R, &str, &str); 8] = [
    (R::Health, "GET", "/health"),
    (R::Metrics, "GET", "/metrics"),
    (R::Products, "GET", "/products"),
    (R::Product, "GET", "/products/{}"),
    (R::CartPost, "POST", "/cart/{}"),
    (R::CartGet, "GET", "/cart/{}"),
    (R::OrderPost, "POST", "/orders"),
    (R::Receipt, "GET", "/orders/{}/receipt"),
];

fn match_path(pat: &str, path: &str) -> Option<Vec<String>> {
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

enum Routed {
    Hit(R, Vec<String>),
    Partial(&'static str),
    None,
}

fn route(method: &str, path: &str) -> Routed {
    let mut partial = None;
    for (r, m, pat) in ROUTES.iter() {
        if let Some(p) = match_path(pat, path) {
            if *m == method {
                return Routed::Hit(*r, p);
            }
            if partial.is_none() {
                partial = Some(*m);
            }
        }
    }
    match partial {
        Some(m) => Routed::Partial(m),
        None => Routed::None,
    }
}

fn parse_pydantic_int(s: &str) -> Option<i128> {
    let t = s.trim();
    let d = t.strip_prefix('+').or_else(|| t.strip_prefix('-')).unwrap_or(t);
    if d.is_empty() || !d.bytes().all(|b| b.is_ascii_digit()) || d.len() > 30 {
        return None;
    }
    t.strip_prefix('+').unwrap_or(t).parse::<i128>().ok()
}

async fn handle(st: Arc<State>, req: Request<Incoming>) -> Res {
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let path = decode(&raw_path);
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req
        .headers()
        .get(HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let m = method.as_str();

    let (r, params) = match route(m, &path) {
        Routed::Hit(r, p) => (r, p),
        Routed::Partial(allow) => {
            return Err(Fail::Http(
                StatusCode::METHOD_NOT_ALLOWED,
                json!({"detail": "Method Not Allowed"}),
                Some(allow),
            ))
        }
        Routed::None => {
            // redirect_slashes
            let alt = if let Some(s) = path.strip_suffix('/') {
                s.to_string()
            } else {
                format!("{}/", path)
            };
            let hit = ROUTES.iter().any(|(_, _, pat)| match_path(pat, &alt).is_some());
            if hit {
                let mut loc = format!("http://{}{}", host, alt);
                if !query.is_empty() {
                    loc.push('?');
                    loc.push_str(&query);
                }
                return Ok(Resp {
                    status: StatusCode::TEMPORARY_REDIRECT,
                    ctype: "",
                    body: String::new(),
                    allow: None,
                    location: Some(loc),
                });
            }
            return Err(not_found());
        }
    };

    match r {
        R::Health => Ok(jresp(200, json!({"status": "ok"}))),
        R::Metrics => {
            let mut out = Map::new();
            {
                let mt = st.metrics.lock().unwrap();
                for (route, samples) in mt.lat.iter() {
                    let mut s: Vec<f64> = samples.iter().cloned().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let r1 = |x: f64| (x * 10.0).round() / 10.0;
                    let (p50, p95) = if s.is_empty() {
                        (Value::Null, Value::Null)
                    } else {
                        let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                        let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                        (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
                    };
                    out.insert(
                        route.clone(),
                        json!({
                            "count": mt.count.get(route).copied().unwrap_or(0),
                            "errors": mt.errors.get(route).copied().unwrap_or(0),
                            "p50_ms": p50,
                            "p95_ms": p95,
                        }),
                    );
                }
            }
            let q = async {
                let a: i64 = st.rds.run(redis::cmd("LLEN").arg("orders").clone()).await.map_err(|_| ())?;
                let b: i64 = st.rds.run(redis::cmd("LLEN").arg("orders:processing").clone()).await.map_err(|_| ())?;
                let c: i64 = st.rds.run(redis::cmd("LLEN").arg("orders:failed").clone()).await.map_err(|_| ())?;
                Ok::<_, ()>((a, b, c))
            }
            .await;
            out.insert(
                "queue".into(),
                match q {
                    Ok((a, b, c)) => json!({"orders_pending": a, "orders_processing": b, "orders_failed": c}),
                    Err(_) => json!({"error": "redis error"}),
                },
            );
            Ok(jresp(200, Value::Object(out)))
        }
        R::Products => {
            let mut category = "cat-1".to_string();
            for (k, v) in parse_query(&query) {
                if k == "category" {
                    category = v;
                }
            }
            let conn = st.pool.get().await?;
            let rows = conn
                .c()
                .query(
                    "SELECT id, name, price::float8 AS p FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                    &[&category],
                )
                .await
                .map_err(|_| Fail::Internal)?;
            let mut arr = vec![];
            for r in rows.iter() {
                let id: i64 = r
                    .try_get::<_, i32>(0)
                    .map(|x| x as i64)
                    .or_else(|_| r.try_get::<_, i64>(0))
                    .map_err(|_| Fail::Internal)?;
                let name: String = r.try_get(1).map_err(|_| Fail::Internal)?;
                let price: f64 = r.try_get(2).map_err(|_| Fail::Internal)?;
                arr.push(json!({"id": id, "name": name, "price": price}));
            }
            conn.ok();
            Ok(jresp(200, Value::Array(arr)))
        }
        R::Product => {
            let raw = &params[0];
            let pid = match parse_pydantic_int(raw) {
                Some(v) => v,
                None => {
                    return Err(Fail::Http(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        json!({"detail": [{
                            "type": "int_parsing",
                            "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw,
                        }]}),
                        None,
                    ))
                }
            };
            let pid: i64 = if pid > i64::MAX as i128 || pid < i64::MIN as i128 { -1 } else { pid as i64 };
            let conn = st.pool.get().await?;
            conn.c().simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Fail::Internal)?;
            // id column may be int4 or int8: compare through a cast-free numeric param
            let row = conn
                .c()
                .query_opt(
                    "SELECT id::int8, name, price::float8, category FROM products WHERE id = $1::int8",
                    &[&pid],
                )
                .await
                .map_err(|_| Fail::Internal)?;
            conn.ok();
            let row = row.ok_or_else(not_found)?;
            let id: i64 = row.try_get(0).map_err(|_| Fail::Internal)?;
            let name: String = row.try_get(1).map_err(|_| Fail::Internal)?;
            let price: f64 = row.try_get(2).map_err(|_| Fail::Internal)?;
            let cat: String = row.try_get(3).map_err(|_| Fail::Internal)?;
            Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
        R::CartPost => {
            let user = &params[0];
            let bytes = req.into_body().collect().await.map_err(|_| Fail::Internal)?.to_bytes();
            let body = parse_body(&bytes)?;
            let pid = body.as_object().and_then(|o| o.get("product_id")).ok_or(Fail::Internal)?;
            let key = format!("cart:{}", user);
            let _: i64 = st
                .rds
                .run(redis::cmd("HSET").arg(&key).arg(py_str(pid)).arg(body.to_string()).clone())
                .await?;
            let _: i64 = st.rds.run(redis::cmd("EXPIRE").arg(&key).arg(3600).clone()).await?;
            Ok(jresp(200, json!({"ok": true})))
        }
        R::CartGet => {
            let key = format!("cart:{}", params[0]);
            let h: Vec<(String, String)> = st.rds.run(redis::cmd("HGETALL").arg(&key).clone()).await?;
            let mut o = Map::new();
            for (k, v) in h {
                o.insert(k, serde_json::from_str::<Value>(&v).map_err(|_| Fail::Internal)?);
            }
            Ok(jresp(200, Value::Object(o)))
        }
        R::OrderPost => {
            let bytes = req.into_body().collect().await.map_err(|_| Fail::Internal)?.to_bytes();
            let body = parse_body(&bytes)?;
            let o = body.as_object().ok_or(Fail::Internal)?;
            let user_id = o.get("user_id").ok_or(Fail::Internal)?;
            let items = o.get("items").ok_or(Fail::Internal)?;
            let id = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": id, "user_id": user_id, "items": items});
            let _: i64 = st
                .rds
                .run(redis::cmd("LPUSH").arg("orders").arg(order.to_string()).clone())
                .await?;
            Ok(jresp(202, json!({"id": id, "status": "queued"})))
        }
        R::Receipt => {
            let path = format!("{}/{}.txt", st.receipts.trim_end_matches('/'), params[0]);
            let p2 = path.clone();
            let r = tokio::task::spawn_blocking(move || {
                if !std::path::Path::new(&p2).exists() {
                    return Ok(None);
                }
                std::fs::read(&p2).map(Some)
            })
            .await
            .map_err(|_| Fail::Internal)?;
            match r {
                Ok(None) => Err(Fail::Http(
                    StatusCode::NOT_FOUND,
                    json!({"detail": "receipt not ready"}),
                    None,
                )),
                Ok(Some(b)) => {
                    let s = String::from_utf8(b).map_err(|_| Fail::Internal)?;
                    let s = s.replace("\r\n", "\n").replace('\r', "\n");
                    Ok(Resp {
                        status: StatusCode::OK,
                        ctype: "text/plain; charset=utf-8",
                        body: s,
                        allow: None,
                        location: None,
                    })
                }
                Err(_) => Err(Fail::Internal),
            }
        }
    }
}

fn to_response(r: Resp) -> Response<Full<Bytes>> {
    let mut b = Response::builder().status(r.status);
    if !r.ctype.is_empty() {
        b = b.header(CONTENT_TYPE, r.ctype);
    }
    if let Some(a) = r.allow {
        b = b.header(ALLOW, HeaderValue::from_static(a));
    }
    if let Some(l) = r.location {
        if let Ok(v) = HeaderValue::from_str(&l) {
            b = b.header(LOCATION, v);
        }
    }
    b.body(Full::new(Bytes::from(r.body))).unwrap()
}

async fn service(st: Arc<State>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let path = decode(req.uri().path());
    let route_name = {
        let seg = path.split('/').nth(1).unwrap_or("");
        if seg.is_empty() { "root".to_string() } else { seg.to_string() }
    };
    let start = Instant::now();
    let res = handle(st.clone(), req).await;
    let resp = match res {
        Ok(r) => Some(r),
        Err(Fail::PoolTimeout) => Some(jresp(503, json!({"error": "database busy"}))),
        Err(Fail::CacheError) => Some(jresp(500, json!({"error": "cache error"}))),
        Err(Fail::Http(s, v, allow)) => {
            let mut r = jresp(s.as_u16(), v);
            r.allow = allow;
            Some(r)
        }
        Err(Fail::Internal) => None,
    };
    let mut mt = st.metrics.lock().unwrap();
    match resp {
        Some(r) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let l = mt.lat.entry(route_name.clone()).or_default();
            if l.len() >= 500 {
                l.pop_front();
            }
            l.push_back(ms);
            *mt.count.entry(route_name.clone()).or_insert(0) += 1;
            if r.status.as_u16() >= 500 {
                *mt.errors.entry(route_name).or_insert(0) += 1;
            }
            Ok(to_response(r))
        }
        None => {
            *mt.errors.entry(route_name).or_insert(0) += 1;
            Ok(to_response(jresp(500, json!({"error": "internal error"}))))
        }
    }
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn health_probe() -> ! {
    use std::io::{Read, Write};
    let ok = (|| -> Option<bool> {
        let mut s = std::net::TcpStream::connect("127.0.0.1:8000").ok()?;
        s.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
        s.write_all(b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n").ok()?;
        let mut buf = String::new();
        s.read_to_string(&mut buf).ok()?;
        Some(buf.starts_with("HTTP/1.1 2") || buf.starts_with("HTTP/1.0 2"))
    })();
    std::process::exit(if ok == Some(true) { 0 } else { 1 })
}

#[tokio::main]
async fn main() {
    let argv0 = std::env::args().next().unwrap_or_default();
    if argv0.rsplit('/').next() == Some("python") {
        tokio::task::block_in_place(|| health_probe());
    }
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let tmo: f64 = env("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let pool = Arc::new(Pool {
        dsn: cfg,
        sem: Arc::new(Semaphore::new(max)),
        idle: Mutex::new(vec![]),
        timeout: Duration::from_secs_f64(tmo),
    });
    {
        let p = pool.clone();
        tokio::spawn(async move {
            // min_size=1: open one connection in the background
            if let Some(c) = connect(&p.dsn).await {
                p.idle.lock().unwrap().push(c);
            }
        });
    }
    let client = redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("REDIS_URL");
    let st = Arc::new(State {
        pool,
        rds: Rds { client, conn: tokio::sync::Mutex::new(None) },
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    loop {
        let (sock, _) = match listener.accept().await {
            Ok(x) => x,
            Err(_) => continue,
        };
        let st = st.clone();
        tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(sock), service_fn(move |r| service(st.clone(), r)))
                .await;
        });
    }
}
