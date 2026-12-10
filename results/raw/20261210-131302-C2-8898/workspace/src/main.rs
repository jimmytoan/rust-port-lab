mod pyjson;
mod redisc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use pyjson::{esc_str, float_repr, Val};
use redisc::{RErr, Redis, Reply};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// ------------------------------------------------------------------ pool
struct Pool {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
    timeout: Duration,
}

struct Conn {
    client: Option<tokio_postgres::Client>,
    pool: &'static Pool,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Conn {
    fn drop(&mut self) {
        if let Some(c) = self.client.take() {
            if !c.is_closed() {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}

impl Conn {
    fn c(&self) -> &tokio_postgres::Client {
        self.client.as_ref().unwrap()
    }
}

impl Pool {
    async fn connect(&self) -> Option<tokio_postgres::Client> {
        match self.cfg.connect(tokio_postgres::NoTls).await {
            Ok((client, conn)) => {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                Some(client)
            }
            Err(_) => None,
        }
    }

    /// None == PoolTimeout
    async fn get(&'static self) -> Option<Conn> {
        let fut = async {
            let permit = self.sem.clone().acquire_owned().await.ok()?;
            loop {
                let cand = self.idle.lock().unwrap().pop();
                if let Some(c) = cand {
                    // like psycopg-pool: no health check on checkout; a dead idle connection fails the request
                    return Some(Conn { client: Some(c), pool: self, _permit: permit });
                }
                if let Some(c) = self.connect().await {
                    return Some(Conn { client: Some(c), pool: self, _permit: permit });
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(self.timeout, fut).await.ok().flatten()
    }
}

// ------------------------------------------------------------------ app state
#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    rds: Redis,
    receipts_dir: String,
    pool_max: usize,
    metrics: Mutex<Metrics>,
}

static APP: OnceLock<App> = OnceLock::new();
fn app() -> &'static App {
    APP.get().unwrap()
}

// ------------------------------------------------------------------ responses
struct R {
    status: u16,
    ctype: Option<&'static str>,
    body: String,
    allow: Option<&'static str>,
    location: Option<String>,
}

enum Out {
    Resp(R),
    /// unhandled exception -> generic 500 (counted as error only)
    Fatal,
}

const JSON: &str = "application/json";

fn json(status: u16, body: String) -> Out {
    Out::Resp(R { status, ctype: Some(JSON), body, allow: None, location: None })
}
fn detail(status: u16, msg: &str) -> Out {
    json(status, format!("{{\"detail\":{}}}", esc_str(msg)))
}
fn err_json(status: u16, msg: &str) -> Out {
    json(status, format!("{{\"error\":{}}}", esc_str(msg)))
}

// ------------------------------------------------------------------ request parsing helpers
fn pct_decode(s: &str, plus: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() && b[i + 1].is_ascii_hexdigit() && b[i + 2].is_ascii_hexdigit() => {
                out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                i += 3;
            }
            b'+' if plus => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_last(q: &str, key: &str) -> Option<String> {
    let mut found = None;
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = match part.split_once('=') {
            Some((k, v)) => (k, v),
            None => (part, ""),
        };
        if pct_decode(k, true) == key {
            found = Some(pct_decode(v, true));
        }
    }
    found
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Rt {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrderPost,
    Receipt,
    Static(usize),
}

const ROUTES: &[(Rt, &str, &str)] = &[
    (Rt::Static(0), "GET, HEAD", "/openapi.json"),
    (Rt::Static(1), "GET, HEAD", "/docs"),
    (Rt::Static(2), "GET, HEAD", "/docs/oauth2-redirect"),
    (Rt::Static(3), "GET, HEAD", "/redoc"),
    (Rt::Health, "GET", "/health"),
    (Rt::Metrics, "GET", "/metrics"),
    (Rt::Products, "GET", "/products"),
    (Rt::Product, "GET", "/products/{}"),
    (Rt::CartPost, "POST", "/cart/{}"),
    (Rt::CartGet, "GET", "/cart/{}"),
    (Rt::OrderPost, "POST", "/orders"),
    (Rt::Receipt, "GET", "/orders/{}/receipt"),
];

/// returns the single path parameter if the pattern matches the path.
fn pat_match(pat: &str, path: &str) -> Option<Option<String>> {
    let ps: Vec<&str> = pat.split('/').collect();
    let xs: Vec<&str> = path.split('/').collect();
    if ps.len() != xs.len() {
        return None;
    }
    let mut param = None;
    for (p, x) in ps.iter().zip(xs.iter()) {
        if *p == "{}" {
            if x.is_empty() {
                return None;
            }
            param = Some(x.to_string());
        } else if p != x {
            return None;
        }
    }
    Some(param)
}

/// Starlette router semantics: Full match | first Partial (method mismatch) | None
fn route(method: &str, path: &str) -> (Option<(Rt, Option<String>)>, Option<&'static str>, bool) {
    let mut partial: Option<&'static str> = None;
    let mut any = false;
    for (rt, m, pat) in ROUTES {
        if let Some(p) = pat_match(pat, path) {
            any = true;
            if m.split(", ").any(|x| x == method) {
                return (Some((*rt, p)), None, true);
            }
            if partial.is_none() {
                partial = Some(m);
            }
        }
    }
    (None, partial, any)
}

// pydantic int parsing of a path string
enum PInt {
    Val(i64),
    Big,
    Bad(&'static str),
}

fn parse_int(s: &str) -> PInt {
    const MSG1: &str = "Input should be a valid integer, unable to parse string as an integer";
    let t = s.trim();
    let t = t.strip_prefix(['+', '-']).map(|r| (t.starts_with('-'), r)).unwrap_or((false, t));
    let (neg, body) = t;
    let (ip, fp) = match body.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (body, None),
    };
    let ok_int = !ip.is_empty()
        && ip.bytes().all(|c| c.is_ascii_digit() || c == b'_')
        && !ip.starts_with('_')
        && !ip.ends_with('_')
        && !ip.contains("__");
    let ok_frac = match fp {
        None => true,
        Some(f) => !f.is_empty() && f.bytes().all(|c| c == b'0'),
    };
    if !ok_int || !ok_frac {
        return PInt::Bad(MSG1);
    }
    let digits: String = ip.chars().filter(|c| *c != '_').collect();
    match format!("{}{}", if neg { "-" } else { "" }, digits).parse::<i64>() {
        Ok(v) => PInt::Val(v),
        Err(_) => PInt::Big,
    }
}

const STATIC: [(&str, &str); 4] = [
    ("application/json", include_str!("../static/openapi.json.body")),
    ("text/html; charset=utf-8", include_str!("../static/docs.body")),
    ("text/html; charset=utf-8", include_str!("../static/docs_oauth2-redirect.body")),
    ("text/html; charset=utf-8", include_str!("../static/redoc.body")),
];

// ------------------------------------------------------------------ handlers
async fn health() -> Out {
    json(200, "{\"status\":\"ok\"}".into())
}

async fn llen(key: &str) -> Result<i64, String> {
    match app().rds.cmd(&["LLEN", key]).await {
        Ok(Reply::Int(n)) => Ok(n),
        Ok(_) => Err("unexpected reply".into()),
        Err(RErr::Response(m)) | Err(RErr::Other(m)) => Err(m),
    }
}

async fn metrics() -> Out {
    let mut items: Vec<(String, String)> = Vec::new();
    {
        let m = app().metrics.lock().unwrap();
        for route in &m.order {
            let mut s: Vec<f64> = m.lat[route].iter().copied().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let (p50, p95) = if s.is_empty() {
                ("null".to_string(), "null".to_string())
            } else {
                let r = |x: f64| float_repr(format!("{:.1}", x).parse::<f64>().unwrap());
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let v95 = if i95 < 0 { s[(s.len() as i64 + i95) as usize] } else { s[i95 as usize] };
                (r(s[s.len() / 2]), r(v95))
            };
            let body = format!(
                "{{\"count\":{},\"errors\":{},\"p50_ms\":{},\"p95_ms\":{}}}",
                m.count.get(route).copied().unwrap_or(0),
                m.errors.get(route).copied().unwrap_or(0),
                p50,
                p95
            );
            items.push((route.clone(), body));
        }
    }
    let q = async {
        let a = llen("orders").await?;
        let b = llen("orders:processing").await?;
        let c = llen("orders:failed").await?;
        Ok::<_, String>((a, b, c))
    }
    .await;
    let qbody = match q {
        Ok((a, b, c)) => format!("{{\"orders_pending\":{a},\"orders_processing\":{b},\"orders_failed\":{c}}}"),
        Err(e) => format!("{{\"error\":{}}}", esc_str(&e)),
    };
    if let Some(e) = items.iter_mut().find(|(k, _)| k == "queue") {
        e.1 = qbody;
    } else {
        items.push(("queue".into(), qbody));
    }
    let body = items.iter().map(|(k, v)| format!("{}:{}", esc_str(k), v)).collect::<Vec<_>>().join(",");
    json(200, format!("{{{body}}}"))
}

async fn products(query: &str) -> Out {
    let category = query_last(query, "category").unwrap_or_else(|| "cat-1".to_string());
    let Some(conn) = app().pool.get().await else { return pool_timeout() };
    let rows = match conn
        .c()
        .query(
            "SELECT id::int8, name::text, price::text AS p FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&category],
        )
        .await
    {
        Ok(r) => r,
        Err(_) => return Out::Fatal,
    };
    drop(conn);
    let mut parts = Vec::new();
    for r in rows {
        let id: i64 = r.get(0);
        let name: String = r.get(1);
        let price: String = r.get(2);
        let Ok(p) = price.parse::<f64>() else { return Out::Fatal };
        parts.push(format!("{{\"id\":{},\"name\":{},\"price\":{}}}", id, esc_str(&name), float_repr(p)));
    }
    json(200, format!("[{}]", parts.join(",")))
}

fn pool_timeout() -> Out {
    eprintln!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", app().pool.timeout.as_secs_f64(), app().pool_max);
    err_json(503, "database busy")
}

async fn product(pid: &str) -> Out {
    let parsed = parse_int(pid);
    if let PInt::Bad(msg) = parsed {
        return json(
            422,
            format!(
                "{{\"detail\":[{{\"type\":\"int_parsing\",\"loc\":[\"path\",\"pid\"],\"msg\":{},\"input\":{}}}]}}",
                esc_str(msg),
                esc_str(pid)
            ),
        );
    }
    let Some(conn) = app().pool.get().await else { return pool_timeout() };
    if conn.c().simple_query("SELECT pg_sleep(0.05)").await.is_err() {
        return Out::Fatal;
    }
    let row = match parsed {
        PInt::Val(v) => match conn.c().query_opt("SELECT id::int8, name::text, price::text, category::text FROM products WHERE id = $1::int8", &[&v]).await {
            Ok(r) => r,
            Err(_) => return Out::Fatal,
        },
        _ => None,
    };
    drop(conn);
    let Some(r) = row else { return detail(404, "Not Found") };
    let id: i64 = r.get(0);
    let name: String = r.get(1);
    let price: String = r.get(2);
    let cat: Option<String> = r.get(3);
    let Ok(p) = price.parse::<f64>() else { return Out::Fatal };
    json(
        200,
        format!(
            "{{\"id\":{},\"name\":{},\"price\":{},\"category\":{}}}",
            id,
            esc_str(&name),
            float_repr(p),
            match cat {
                Some(c) => esc_str(&c),
                None => "null".into(),
            }
        ),
    )
}

fn redis_out(e: RErr) -> Out {
    match e {
        RErr::Response(m) => {
            eprintln!("redis error: {m}");
            err_json(500, "cache error")
        }
        RErr::Other(_) => Out::Fatal,
    }
}

fn dict_get<'a>(v: &'a Val, key: &str) -> Option<&'a Val> {
    match v {
        Val::Dict(d) => {
            let k = pyjson::s16(key);
            d.iter().find(|(kk, _)| *kk == k).map(|(_, v)| v)
        }
        _ => None,
    }
}

async fn add_to_cart(user: &str, body: &[u8]) -> Out {
    let Ok(b) = pyjson::loads(body) else { return Out::Fatal };
    let Some(pid) = dict_get(&b, "product_id") else { return Out::Fatal };
    let Ok(field) = pyjson::py_str(pid) else { return Out::Fatal };
    let Ok(dumped) = pyjson::dumps(&b, true) else { return Out::Fatal };
    let key = format!("cart:{user}");
    if let Err(e) = app().rds.cmd(&["HSET", &key, &field, &dumped]).await {
        return redis_out(e);
    }
    if let Err(e) = app().rds.cmd(&["EXPIRE", &key, "3600"]).await {
        return redis_out(e);
    }
    json(200, "{\"ok\":true}".into())
}

async fn get_cart(user: &str) -> Out {
    let key = format!("cart:{user}");
    let reply = match app().rds.cmd(&["HGETALL", &key]).await {
        Ok(r) => r,
        Err(e) => return redis_out(e),
    };
    let Reply::Arr(items) = reply else { return Out::Fatal };
    let mut parts = Vec::new();
    let mut it = items.into_iter();
    // decode_responses=True: whole reply decoded before json.loads
    let mut pairs = Vec::new();
    while let (Some(Reply::Bulk(k)), Some(Reply::Bulk(v))) = (it.next(), it.next()) {
        let (Ok(k), Ok(v)) = (String::from_utf8(k), String::from_utf8(v)) else { return Out::Fatal };
        pairs.push((k, v));
    }
    // python dict comprehension: duplicate keys impossible in a hash
    for (k, v) in pairs {
        let Ok(val) = pyjson::loads(v.as_bytes()) else { return Out::Fatal };
        let Ok(s) = pyjson::dumps(&val, false) else { return Out::Fatal };
        let Ok(ks) = pyjson::escape(&pyjson::s16(&k), false) else { return Out::Fatal };
        parts.push(format!("{ks}:{s}"));
    }
    json(200, format!("{{{}}}", parts.join(",")))
}

async fn create_order(body: &[u8]) -> Out {
    let Ok(b) = pyjson::loads(body) else { return Out::Fatal };
    let Some(uid) = dict_get(&b, "user_id") else { return Out::Fatal };
    let Some(items) = dict_get(&b, "items") else { return Out::Fatal };
    let id = uuid::Uuid::new_v4().to_string();
    let order = Val::Dict(vec![
        (pyjson::s16("id"), Val::Str(pyjson::s16(&id))),
        (pyjson::s16("user_id"), uid.clone()),
        (pyjson::s16("items"), items.clone()),
    ]);
    let Ok(s) = pyjson::dumps(&order, true) else { return Out::Fatal };
    if let Err(e) = app().rds.cmd(&["LPUSH", "orders", &s]).await {
        return redis_out(e);
    }
    json(202, format!("{{\"id\":\"{id}\",\"status\":\"queued\"}}"))
}

async fn receipt(oid: &str) -> Out {
    let path = format!("{}/{}.txt", app().receipts_dir.trim_end_matches('/'), oid);
    let path = if app().receipts_dir.ends_with('/') || app().receipts_dir.is_empty() {
        format!("{}{}.txt", app().receipts_dir, oid)
    } else {
        path
    };
    if oid.contains('\0') || std::fs::metadata(&path).is_err() {
        return detail(404, "receipt not ready");
    }
    let data = match tokio::fs::read(&path).await {
        Ok(d) => d,
        Err(_) => return Out::Fatal,
    };
    let Ok(text) = String::from_utf8(data) else { return Out::Fatal };
    let text = text.replace("\r\n", "\n").replace('\r', "\n");
    Out::Resp(R { status: 200, ctype: Some("text/plain; charset=utf-8"), body: text, allow: None, location: None })
}

async fn dispatch(method: &str, path: &str, query: &str, body: Bytes, raw_has_query: bool) -> Out {
    let (full, partial, any) = route(method, path);
    if let Some((rt, p)) = full {
        let p = p.unwrap_or_default();
        return match rt {
            Rt::Health => health().await,
            Rt::Metrics => metrics().await,
            Rt::Products => products(query).await,
            Rt::Product => product(&p).await,
            Rt::CartPost => add_to_cart(&p, &body).await,
            Rt::CartGet => get_cart(&p).await,
            Rt::OrderPost => create_order(&body).await,
            Rt::Receipt => receipt(&p).await,
            Rt::Static(i) => {
                let (ct, body) = STATIC[i];
                Out::Resp(R { status: 200, ctype: Some(ct), body: body.to_string(), allow: None, location: None })
            }
        };
    }
    if let Some(allow) = partial {
        return Out::Resp(R {
            status: 405,
            ctype: Some(JSON),
            body: "{\"detail\":\"Method Not Allowed\"}".into(),
            allow: Some(allow),
            location: None,
        });
    }
    let _ = any;
    if path != "/" {
        let alt = if path.ends_with('/') { path.trim_end_matches('/').to_string() } else { format!("{path}/") };
        let (f2, p2, _) = route(method, &alt);
        if f2.is_some() || p2.is_some() {
            let mut loc = alt;
            if raw_has_query {
                loc.push('?');
                loc.push_str(query);
            }
            return Out::Resp(R { status: 307, ctype: None, body: String::new(), allow: None, location: Some(loc) });
        }
    }
    detail(404, "Not Found")
}

async fn handle(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().map(|s| s.to_string());
    let path = pct_decode(&raw_path, false);
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };
    let route_name = {
        let r = path.split('/').nth(1).unwrap_or("");
        if r.is_empty() { "root".to_string() } else { r.to_string() }
    };
    let start = Instant::now();
    let out = dispatch(&method, &path, query.as_deref().unwrap_or(""), body, query.is_some()).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let r = match out {
        Out::Fatal => {
            let mut m = app().metrics.lock().unwrap();
            *m.errors.entry(route_name).or_insert(0) += 1;
            drop(m);
            R { status: 500, ctype: Some(JSON), body: "{\"error\":\"internal error\"}".into(), allow: None, location: None }
        }
        Out::Resp(r) => {
            let mut m = app().metrics.lock().unwrap();
            if !m.lat.contains_key(&route_name) {
                m.order.push(route_name.clone());
            }
            let d = m.lat.entry(route_name.clone()).or_default();
            d.push_back(ms);
            if d.len() > 500 {
                d.pop_front();
            }
            *m.count.entry(route_name.clone()).or_insert(0) += 1;
            if r.status >= 500 {
                *m.errors.entry(route_name).or_insert(0) += 1;
            }
            r
        }
    };
    let mut b = Response::builder().status(r.status);
    if let Some(c) = r.ctype {
        b = b.header("content-type", c);
    }
    if let Some(a) = r.allow {
        b = b.header("allow", a);
    }
    if let Some(l) = r.location {
        b = b.header("location", l);
    }
    Ok(b.body(Full::new(Bytes::from(r.body))).unwrap())
}

fn env_req(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {k}"))
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut cfg = tokio_postgres::Config::new();
        cfg.host(&env_req("DB_HOST"));
        cfg.port(std::env::var("DB_PORT").unwrap_or("5432".into()).parse().expect("DB_PORT"));
        cfg.dbname(&env_req("DB_NAME"));
        cfg.user(&env_req("DB_USER"));
        cfg.password(env_req("DB_PASSWORD"));
        cfg.connect_timeout(Duration::from_secs(2));
        let pool_max: usize = std::env::var("DB_POOL_MAX").unwrap_or("10".into()).parse().expect("DB_POOL_MAX");
        let timeout: f64 = std::env::var("DB_POOL_TIMEOUT").unwrap_or("3".into()).parse().expect("DB_POOL_TIMEOUT");
        let state = App {
            pool: Pool {
                sem: Arc::new(Semaphore::new(pool_max)),
                idle: Mutex::new(Vec::new()),
                cfg,
                timeout: Duration::from_secs_f64(timeout),
            },
            rds: Redis::from_url(&env_req("REDIS_URL")),
            receipts_dir: std::env::var("RECEIPTS_DIR").unwrap_or("/data/receipts".into()),
            pool_max,
            metrics: Mutex::new(Metrics::default()),
        };
        if APP.set(state).is_err() {
            panic!("init");
        }
        tokio::spawn(async {
            if let Some(c) = app().pool.connect().await {
                app().pool.idle.lock().unwrap().push(c);
            }
        });
        eprintln!("api started pool_max={} db_host={}", pool_max, env_req("DB_HOST"));
        let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
        loop {
            let Ok((s, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let io = hyper_util::rt::TokioIo::new(s);
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(io, service_fn(handle)).await;
            });
        }
    });
}
