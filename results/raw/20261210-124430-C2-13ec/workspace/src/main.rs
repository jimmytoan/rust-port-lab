use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

// ---------------------------------------------------------------- responses
struct Resp {
    status: u16,
    ctype: &'static str,
    body: Vec<u8>,
    allow: Option<&'static str>,
    location: Option<String>,
}

fn jresp(status: u16, v: Value) -> Resp {
    Resp {
        status,
        ctype: "application/json",
        body: serde_json::to_vec(&v).unwrap_or_default(),
        allow: None,
        location: None,
    }
}
fn detail(status: u16, msg: &str) -> Resp {
    jresp(status, json!({ "detail": msg }))
}
fn internal() -> Resp {
    jresp(500, json!({ "error": "internal error" }))
}

// `Err` = unhandled exception (handled by Starlette's outermost handler: counted as error only)
type HResult = Result<Resp, Resp>;

// ---------------------------------------------------------------- metrics
#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

// ---------------------------------------------------------------- db pool
struct Pool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
    timeout: Duration,
}

enum DbErr {
    Timeout,
    Other,
}

struct Conn<'a> {
    pool: &'a Pool,
    client: Option<tokio_postgres::Client>,
    _permit: tokio::sync::OwnedSemaphorePermit,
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

impl Pool {
    async fn get(&self) -> Result<Conn<'_>, DbErr> {
        let fut = async {
            let permit = self.sem.clone().acquire_owned().await.ok()?;
            loop {
                let cand = self.idle.lock().unwrap().pop();
                if let Some(c) = cand {
                    return Some((permit, c));
                }
                match self.cfg.connect(tokio_postgres::NoTls).await {
                    Ok((client, connection)) => {
                        tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        return Some((permit, client));
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        };
        match tokio::time::timeout(self.timeout, fut).await {
            Ok(Some((permit, c))) => Ok(Conn { pool: self, client: Some(c), _permit: permit }),
            _ => Err(DbErr::Timeout),
        }
    }
}

// ---------------------------------------------------------------- redis
struct Rds {
    client: redis::Client,
    conn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
}

impl Rds {
    async fn conn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        let mut g = self.conn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = tokio::time::timeout(Duration::from_secs(5), self.client.get_multiplexed_async_connection())
            .await
            .map_err(|_| redis::RedisError::from((redis::ErrorKind::IoError, "connect timeout")))??;
        *g = Some(c.clone());
        Ok(c)
    }
    async fn run<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T, redis::RedisError> {
        let mut last = None;
        for _ in 0..3 {
            let mut c = match self.conn().await {
                Ok(c) => c,
                Err(e) => {
                    last = Some(e);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            match cmd.query_async::<T>(&mut c).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() {
                        *self.conn.lock().await = None;
                        last = Some(e);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Err(last.unwrap())
    }
}

fn redis_err(e: &redis::RedisError) -> Resp {
    match e.kind() {
        redis::ErrorKind::ResponseError | redis::ErrorKind::ExtensionError => {
            jresp(500, json!({ "error": "cache error" }))
        }
        _ => internal(),
    }
}

struct State {
    pool: Pool,
    rds: Rds,
    receipts: String,
    metrics: Mutex<Metrics>,
    pool_max: usize,
}

// ---------------------------------------------------------------- routing
#[derive(Clone)]
enum Kind {
    Health,
    Metrics,
    Products,
    Product(String),
    CartPost(String),
    CartGet(String),
    Orders,
    Receipt(String),
}

fn match_path(path: &str) -> Vec<(&'static str, Kind)> {
    let segs: Vec<&str> = path.split('/').collect();
    let mut v = vec![];
    if segs.len() < 2 || !segs[0].is_empty() {
        return v;
    }
    let rest = &segs[1..];
    let ok = |s: &&str| !s.is_empty();
    match rest {
        ["health"] => v.push(("GET", Kind::Health)),
        ["metrics"] => v.push(("GET", Kind::Metrics)),
        ["products"] => v.push(("GET", Kind::Products)),
        ["products", p] if ok(p) => v.push(("GET", Kind::Product(p.to_string()))),
        ["cart", u] if ok(u) => {
            v.push(("POST", Kind::CartPost(u.to_string())));
            v.push(("GET", Kind::CartGet(u.to_string())));
        }
        ["orders"] => v.push(("POST", Kind::Orders)),
        ["orders", o, "receipt"] if ok(o) => v.push(("GET", Kind::Receipt(o.to_string()))),
        _ => {}
    }
    v
}

fn parse_pid(s: &str) -> Result<Option<i64>, Resp> {
    let t = s.trim();
    let body = t.strip_prefix(['+', '-']).unwrap_or(t);
    if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(t.parse::<i64>().ok()); // None = integer outside i64 -> never matches a row
    }
    let err = |ty: &str, msg: &str| {
        jresp(
            422,
            json!({"detail":[{"type":ty,"loc":["path","pid"],"msg":msg,"input":s}]}),
        )
    };
    if let Ok(f) = t.parse::<f64>() {
        if f.is_finite() && t.bytes().all(|b| b"0123456789+-.eE".contains(&b)) {
            if f.fract() == 0.0 {
                return Ok(if f.abs() < 9.2e18 { Some(f as i64) } else { None });
            }
            return Err(err(
                "int_from_float",
                "Input should be a valid integer, got a number with a fractional part",
            ));
        }
    }
    Err(err(
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    ))
}

// python str() of a JSON-derived value
fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if let Some(f) = n.as_f64().filter(|_| n.is_f64()) {
                if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e16 {
                    format!("{:.1}", f)
                } else {
                    format!("{:?}", f)
                }
            } else {
                n.to_string()
            }
        }
        Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(o) => format!(
            "{{{}}}",
            o.iter()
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

// ---------------------------------------------------------------- handlers
async fn products(st: &State, query: &str) -> HResult {
    let mut cat = "cat-1".to_string();
    for (k, v) in form_urlencoded::parse(query.as_bytes()) {
        if k == "category" {
            cat = v.into_owned();
        }
    }
    let conn = match st.pool.get().await {
        Ok(c) => c,
        Err(_) => return Ok(jresp(503, json!({"error":"database busy"}))),
    };
    let rows = conn
        .client
        .as_ref()
        .unwrap()
        .query(
            "SELECT id::bigint AS pid, name, price::float8 AS pf FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await
        .map_err(|_| internal())?;
    let mut out = vec![];
    for r in rows {
        let id: i64 = r.try_get(0).map_err(|_| internal())?;
        let name: Option<String> = r.try_get(1).map_err(|_| internal())?;
        let price: f64 = r.try_get(2).map_err(|_| internal())?;
        out.push(json!({"id": id, "name": name, "price": price}));
    }
    Ok(jresp(200, Value::Array(out)))
}

async fn product(st: &State, pid: &str) -> HResult {
    let pid = match parse_pid(pid) {
        Ok(p) => p,
        Err(r) => return Ok(r),
    };
    let conn = match st.pool.get().await {
        Ok(c) => c,
        Err(_) => return Ok(jresp(503, json!({"error":"database busy"}))),
    };
    let c = conn.client.as_ref().unwrap();
    c.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| internal())?;
    let row = match pid {
        Some(p) => c
            .query_opt(
                "SELECT id::bigint, name, price::float8, category FROM products WHERE id = $1::bigint",
                &[&p],
            )
            .await
            .map_err(|_| internal())?,
        None => None,
    };
    match row {
        None => Ok(detail(404, "Not Found")),
        Some(r) => {
            let id: i64 = r.try_get(0).map_err(|_| internal())?;
            let name: Option<String> = r.try_get(1).map_err(|_| internal())?;
            let price: f64 = r.try_get(2).map_err(|_| internal())?;
            let cat: Option<String> = r.try_get(3).map_err(|_| internal())?;
            Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
        }
    }
}

fn parse_body(body: &[u8]) -> Result<Value, Resp> {
    serde_json::from_slice::<Value>(body).map_err(|_| internal())
}

async fn cart_post(st: &State, user: &str, body: &[u8]) -> HResult {
    let b = parse_body(body)?;
    let pidv = b.as_object().and_then(|o| o.get("product_id")).ok_or_else(internal)?;
    let key = format!("cart:{}", user);
    let mut cmd = redis::cmd("HSET");
    cmd.arg(&key).arg(py_str(pidv)).arg(serde_json::to_string(&b).map_err(|_| internal())?);
    st.rds.run::<i64>(cmd).await.map_err(|e| redis_err(&e))?;
    let mut cmd = redis::cmd("EXPIRE");
    cmd.arg(&key).arg(3600);
    st.rds.run::<i64>(cmd).await.map_err(|e| redis_err(&e))?;
    Ok(jresp(200, json!({"ok": true})))
}

async fn cart_get(st: &State, user: &str) -> HResult {
    let mut cmd = redis::cmd("HGETALL");
    cmd.arg(format!("cart:{}", user));
    let flat: Vec<String> = st.rds.run(cmd).await.map_err(|e| redis_err(&e))?;
    let mut m = Map::new();
    for ch in flat.chunks(2) {
        if ch.len() == 2 {
            let v: Value = serde_json::from_str(&ch[1]).map_err(|_| internal())?;
            m.insert(ch[0].clone(), v);
        }
    }
    Ok(jresp(200, Value::Object(m)))
}

async fn orders(st: &State, body: &[u8]) -> HResult {
    let b = parse_body(body)?;
    let o = b.as_object().ok_or_else(internal)?;
    let uid = o.get("user_id").ok_or_else(internal)?;
    let items = o.get("items").ok_or_else(internal)?;
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": uid, "items": items});
    let mut cmd = redis::cmd("LPUSH");
    cmd.arg("orders").arg(serde_json::to_string(&order).map_err(|_| internal())?);
    st.rds.run::<i64>(cmd).await.map_err(|e| redis_err(&e))?;
    Ok(jresp(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(st: &State, oid: &str) -> HResult {
    if oid.contains('\0') {
        return Ok(detail(404, "receipt not ready"));
    }
    let path = if st.receipts.ends_with('/') {
        format!("{}{}.txt", st.receipts, oid)
    } else {
        format!("{}/{}.txt", st.receipts, oid)
    };
    if tokio::fs::metadata(&path).await.is_err() {
        return Ok(detail(404, "receipt not ready"));
    }
    let data = tokio::fs::read(&path).await.map_err(|_| internal())?;
    let s = String::from_utf8(data).map_err(|_| internal())?;
    let s = s.replace("\r\n", "\n").replace('\r', "\n");
    Ok(Resp { status: 200, ctype: "text/plain; charset=utf-8", body: s.into_bytes(), allow: None, location: None })
}

fn pyround1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

async fn metrics(st: &State) -> HResult {
    let mut out = Map::new();
    {
        let m = st.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = ((s.len() as f64 * 0.95) as isize - 1).rem_euclid(s.len() as isize) as usize;
                (json!(pyround1(s[s.len() / 2])), json!(pyround1(s[i95])))
            };
            out.insert(
                route.clone(),
                json!({
                    "count": m.count.get(route).copied().unwrap_or(0),
                    "errors": m.errors.get(route).copied().unwrap_or(0),
                    "p50_ms": p50, "p95_ms": p95
                }),
            );
        }
    }
    let mut q = Map::new();
    let mut err = None;
    for (name, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        let mut cmd = redis::cmd("LLEN");
        cmd.arg(key);
        match st.rds.run::<i64>(cmd).await {
            Ok(n) => {
                q.insert(name.to_string(), json!(n));
            }
            Err(e) => {
                err = Some(e.to_string());
                break;
            }
        }
    }
    out.insert(
        "queue".into(),
        match err {
            Some(e) => json!({ "error": e }),
            None => Value::Object(q),
        },
    );
    Ok(jresp(200, Value::Object(out)))
}

async fn dispatch(st: &State, method: &str, path: &str, query: &str, body: &[u8]) -> HResult {
    let cands = match_path(path);
    if let Some((_, kind)) = cands.iter().find(|(m, _)| *m == method) {
        return match kind {
            Kind::Health => Ok(jresp(200, json!({"status":"ok"}))),
            Kind::Metrics => metrics(st).await,
            Kind::Products => products(st, query).await,
            Kind::Product(p) => product(st, p).await,
            Kind::CartPost(u) => cart_post(st, u, body).await,
            Kind::CartGet(u) => cart_get(st, u).await,
            Kind::Orders => orders(st, body).await,
            Kind::Receipt(o) => receipt(st, o).await,
        };
    }
    if let Some((m, _)) = cands.first() {
        let mut r = detail(405, "Method Not Allowed");
        r.allow = Some(m);
        return Ok(r);
    }
    if path != "/" && path.ends_with('/') {
        let stripped = &path[..path.len() - 1];
        if !match_path(stripped).is_empty() {
            let mut r = Resp { status: 307, ctype: "", body: vec![], allow: None, location: None };
            r.location = Some(if query.is_empty() { stripped.to_string() } else { format!("{}?{}", stripped, query) });
            return Ok(r);
        }
    }
    Ok(detail(404, "Not Found"))
}

async fn handle(st: Arc<State>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };
    let path = percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let route = match path.split('/').nth(1) {
        Some("") | None => "root".to_string(),
        Some(s) => s.to_string(),
    };
    let start = Instant::now();
    let res = dispatch(&st, &method, &path, &query, &body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let resp = match res {
        Ok(r) => {
            let mut m = st.metrics.lock().unwrap();
            let d = m.lat.entry(route.clone()).or_default();
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if r.status >= 500 {
                *m.errors.entry(route).or_insert(0) += 1;
            }
            r
        }
        Err(r) => {
            *st.metrics.lock().unwrap().errors.entry(route).or_insert(0) += 1;
            r
        }
    };
    let mut b = Response::builder().status(resp.status);
    if !resp.ctype.is_empty() {
        b = b.header("content-type", resp.ctype);
    }
    if let Some(a) = resp.allow {
        b = b.header("allow", a);
    }
    if let Some(l) = resp.location {
        b = b.header("location", l);
    }
    Ok(b.body(Full::new(Bytes::from(resp.body))).unwrap())
}

fn env_or(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}
fn env_req(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k))
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env_req("DB_HOST"));
    cfg.port(env_or("DB_PORT", "5432").parse().expect("DB_PORT"));
    cfg.dbname(&env_req("DB_NAME"));
    cfg.user(&env_req("DB_USER"));
    cfg.password(env_req("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env_or("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let timeout: f64 = env_or("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let st = Arc::new(State {
        pool: Pool {
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(vec![]),
            cfg,
            timeout: Duration::from_secs_f64(timeout),
        },
        rds: Rds {
            client: redis::Client::open(env_req("REDIS_URL")).expect("REDIS_URL"),
            conn: tokio::sync::Mutex::new(None),
        },
        receipts: env_or("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
        pool_max,
    });
    eprintln!("api started pool_max={}", st.pool_max);
    // psycopg pool min_size=1: one connection is opened at startup
    {
        let st = st.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((client, connection)) = st.pool.cfg.connect(tokio_postgres::NoTls).await {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    st.pool.idle.lock().unwrap().push(client);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
    }
    let listener = TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(x) => x,
            Err(_) => continue,
        };
        let st = st.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| handle(st.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}
