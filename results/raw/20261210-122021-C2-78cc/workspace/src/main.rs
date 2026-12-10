use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Map, Value};
use tokio::sync::Semaphore;

mod pyfmt;

// ---------------------------------------------------------------- config
fn env_req(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {k}"))
}
fn env_or(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

// ---------------------------------------------------------------- errors
enum Fail {
    /// unhandled exception: 500 {"error":"internal error"}, counted as error only
    Internal,
    /// handled responses that still pass through the metrics middleware
    Resp(Resp),
}
struct Resp {
    status: u16,
    ctype: &'static str,
    body: Vec<u8>,
    headers: Vec<(&'static str, String)>,
}
fn jresp(status: u16, v: Value) -> Resp {
    Resp { status, ctype: "application/json", body: v.to_string().into_bytes(), headers: vec![] }
}
fn detail(status: u16, msg: &str) -> Resp {
    jresp(status, json!({ "detail": msg }))
}

// ---------------------------------------------------------------- db pool
struct DbConn {
    client: tokio_postgres::Client,
    list: Option<tokio_postgres::Statement>,
    one: Option<tokio_postgres::Statement>,
}
struct Pool {
    cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<DbConn>>,
    timeout: Duration,
}
async fn connect(cfg: &tokio_postgres::Config) -> Result<DbConn, ()> {
    let r = tokio::time::timeout(Duration::from_secs(2), cfg.connect(tokio_postgres::NoTls)).await;
    match r {
        Ok(Ok((client, conn))) => {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            Ok(DbConn { client, list: None, one: None })
        }
        _ => Err(()),
    }
}
struct PoolGuard<'a> {
    pool: &'a Pool,
    conn: Option<DbConn>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
impl Drop for PoolGuard<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            if !c.client.is_closed() {
                self.pool.idle.lock().unwrap().push(c);
            }
        }
    }
}
impl Pool {
    async fn get(&self) -> Result<PoolGuard<'_>, ()> {
        let deadline = Instant::now() + self.timeout;
        let permit = tokio::time::timeout(self.timeout, self.sem.clone().acquire_owned())
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        loop {
            let c = self.idle.lock().unwrap().pop();
            if let Some(c) = c {
                return Ok(PoolGuard { pool: self, conn: Some(c), _permit: permit });
            }
            if let Ok(c) = connect(&self.cfg).await {
                return Ok(PoolGuard { pool: self, conn: Some(c), _permit: permit });
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(());
            }
            tokio::time::sleep(Duration::from_millis(100).min(deadline - now)).await;
            if Instant::now() >= deadline {
                return Err(());
            }
        }
    }
}

// ---------------------------------------------------------------- redis pool
struct Rds {
    client: redis::Client,
    idle: Mutex<Vec<redis::aio::MultiplexedConnection>>,
}
impl Rds {
    async fn run<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> Result<T, redis::RedisError> {
        let c = self.idle.lock().unwrap().pop();
        let mut c = match c {
            Some(c) => c,
            None => self.client.get_multiplexed_async_connection().await?,
        };
        let r = cmd.query_async::<T>(&mut c).await;
        match &r {
            Ok(_) => self.idle.lock().unwrap().push(c),
            Err(e) if e.code().is_some() => self.idle.lock().unwrap().push(c),
            _ => {}
        }
        r
    }
}
fn redis_fail(e: redis::RedisError) -> Fail {
    if e.code().is_some() {
        Fail::Resp(jresp(500, json!({"error": "cache error"})))
    } else {
        Fail::Internal
    }
}

// ---------------------------------------------------------------- state
struct Metrics {
    lat: Vec<(String, VecDeque<f64>)>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}
struct State {
    pool: Pool,
    rds: Rds,
    receipts: String,
    metrics: Mutex<Metrics>,
}

// ---------------------------------------------------------------- routing
#[derive(Clone)]
enum Route {
    Health,
    Metrics,
    Products,
    Product(String),
    CartPost(String),
    OrdersPost,
    Receipt(String),
}
fn match_path(p: &str) -> Option<(Route, &'static [&'static str])> {
    let seg: Vec<&str> = p.split('/').collect();
    if seg.len() < 2 || !seg[0].is_empty() {
        return None;
    }
    let s = &seg[1..];
    match s {
        ["health"] => Some((Route::Health, &["GET"])),
        ["metrics"] => Some((Route::Metrics, &["GET"])),
        ["products"] => Some((Route::Products, &["GET"])),
        ["products", id] if !id.is_empty() => Some((Route::Product(id.to_string()), &["GET"])),
        ["cart", u] if !u.is_empty() => Some((Route::CartPost(u.to_string()), &["GET", "POST"])),
        ["orders"] => Some((Route::OrdersPost, &["POST"])),
        ["orders", id, "receipt"] if !id.is_empty() => Some((Route::Receipt(id.to_string()), &["GET"])),
        _ => None,
    }
}

fn parse_int(s: &str) -> Option<i128> {
    // pydantic lax str -> int: strip whitespace, optional sign, digits; "N.0" accepted
    let t = s.trim();
    let (neg, rest) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (ip, fp) = match rest.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    if ip.is_empty() || !ip.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(f) = fp {
        if !f.bytes().all(|b| b == b'0') {
            return None;
        }
    }
    let v: i128 = ip.parse().ok().or(Some(i128::MAX))?;
    Some(if neg { -v } else { v })
}

fn get_body_obj(body: &[u8]) -> Result<Map<String, Value>, Fail> {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(m)) => Ok(m),
        _ => Err(Fail::Internal),
    }
}

async fn handle_route(st: &State, route: Route, req_query: Option<String>, body: Bytes) -> Result<Resp, Fail> {
    match route {
        Route::Health => Ok(jresp(200, json!({"status": "ok"}))),
        Route::Metrics => Ok(metrics(st).await),
        Route::Products => {
            let mut category = "cat-1".to_string();
            if let Some(q) = req_query {
                for (k, v) in form_urlencoded::parse(q.as_bytes()) {
                    if k == "category" {
                        category = v.into_owned();
                    }
                }
            }
            let mut g = st.pool.get().await.map_err(|_| pool_timeout(st))?;
            let c = g.conn.as_mut().unwrap();
            if c.list.is_none() {
                c.list = Some(
                    c.client
                        .prepare("SELECT id, name, price::text AS price_txt FROM products WHERE category = $1 ORDER BY price LIMIT 20")
                        .await
                        .map_err(|_| Fail::Internal)?,
                );
            }
            let rows = c.client.query(c.list.as_ref().unwrap(), &[&category]).await.map_err(|_| Fail::Internal)?;
            let mut out = Vec::new();
            for r in rows {
                let id = pg_int(&r, 0).ok_or(Fail::Internal)?;
                let name: String = r.try_get(1).map_err(|_| Fail::Internal)?;
                let price: String = r.try_get(2).map_err(|_| Fail::Internal)?;
                let price: f64 = price.parse().map_err(|_| Fail::Internal)?;
                out.push(json!({"id": id, "name": name, "price": price}));
            }
            Ok(jresp(200, Value::Array(out)))
        }
        Route::Product(raw) => {
            let pid = match parse_int(&raw) {
                Some(v) => v,
                None => {
                    return Ok(jresp(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw}]}),
                    ))
                }
            };
            let mut g = st.pool.get().await.map_err(|_| pool_timeout(st))?;
            let c = g.conn.as_mut().unwrap();
            c.client.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Fail::Internal)?;
            if c.one.is_none() {
                c.one = Some(
                    c.client
                        .prepare("SELECT id, name, price::text AS price_txt, category FROM products WHERE id = $1")
                        .await
                        .map_err(|_| Fail::Internal)?,
                );
            }
            let stmt = c.one.as_ref().unwrap().clone();
            let ty = stmt.params()[0].clone();
            let rows = if ty == tokio_postgres::types::Type::INT4 {
                match i32::try_from(pid) {
                    Ok(v) => c.client.query(&stmt, &[&v]).await,
                    Err(_) => Ok(vec![]),
                }
            } else if ty == tokio_postgres::types::Type::INT2 {
                match i16::try_from(pid) {
                    Ok(v) => c.client.query(&stmt, &[&v]).await,
                    Err(_) => Ok(vec![]),
                }
            } else {
                match i64::try_from(pid) {
                    Ok(v) => c.client.query(&stmt, &[&v]).await,
                    Err(_) => Ok(vec![]),
                }
            }
            .map_err(|_| Fail::Internal)?;
            drop(g);
            match rows.first() {
                None => Ok(detail(404, "Not Found")),
                Some(r) => {
                    let id = pg_int(r, 0).ok_or(Fail::Internal)?;
                    let name: String = r.try_get(1).map_err(|_| Fail::Internal)?;
                    let price: String = r.try_get(2).map_err(|_| Fail::Internal)?;
                    let price: f64 = price.parse().map_err(|_| Fail::Internal)?;
                    let cat: String = r.try_get(3).map_err(|_| Fail::Internal)?;
                    Ok(jresp(200, json!({"id": id, "name": name, "price": price, "category": cat})))
                }
            }
        }
        Route::CartPost(_) => unreachable!(),
        Route::OrdersPost => {
            let m = get_body_obj(&body)?;
            let uid = m.get("user_id").ok_or(Fail::Internal)?;
            let items = m.get("items").ok_or(Fail::Internal)?;
            let id = uuid::Uuid::new_v4().to_string();
            let mut s = String::new();
            s.push_str("{\"id\": ");
            pyfmt::dumps(&Value::String(id.clone()), &mut s);
            s.push_str(", \"user_id\": ");
            pyfmt::dumps(uid, &mut s);
            s.push_str(", \"items\": ");
            pyfmt::dumps(items, &mut s);
            s.push('}');
            st.rds.run::<i64>(redis::cmd("LPUSH").arg("orders").arg(s)).await.map_err(redis_fail)?;
            Ok(jresp(202, json!({"id": id, "status": "queued"})))
        }
        Route::Receipt(oid) => {
            let path = if st.receipts.ends_with('/') || st.receipts.is_empty() {
                format!("{}{}.txt", st.receipts, oid)
            } else {
                format!("{}/{}.txt", st.receipts, oid)
            };
            if !std::path::Path::new(&path).exists() {
                return Ok(detail(404, "receipt not ready"));
            }
            let data = std::fs::read(&path).map_err(|_| Fail::Internal)?;
            let s = String::from_utf8(data).map_err(|_| Fail::Internal)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Resp { status: 200, ctype: "text/plain; charset=utf-8", body: s.into_bytes(), headers: vec![] })
        }
    }
}

fn pg_int(r: &tokio_postgres::Row, i: usize) -> Option<i64> {
    r.try_get::<_, i64>(i)
        .ok()
        .or_else(|| r.try_get::<_, i32>(i).ok().map(|v| v as i64))
        .or_else(|| r.try_get::<_, i16>(i).ok().map(|v| v as i64))
}

fn pool_timeout(_st: &State) -> Fail {
    Fail::Resp(jresp(503, json!({"error": "database busy"})))
}

async fn metrics(st: &State) -> Resp {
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
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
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
    let mut q = Map::new();
    let mut err = None;
    for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match st.rds.run::<i64>(redis::cmd("LLEN").arg(key)).await {
            Ok(n) => {
                q.insert(k.to_string(), json!(n));
            }
            Err(e) => {
                err = Some(e.to_string());
                break;
            }
        }
    }
    match err {
        Some(e) => out.insert("queue".into(), json!({"error": e})),
        None => out.insert("queue".into(), Value::Object(q)),
    };
    jresp(200, Value::Object(out))
}

async fn cart_route(st: &State, method: &Method, user: String, body: Bytes) -> Result<Resp, Fail> {
    let key = format!("cart:{user}");
    if method == Method::POST {
        let m = get_body_obj(&body)?;
        let pid = m.get("product_id").ok_or(Fail::Internal)?;
        let field = pyfmt::py_str(pid);
        let mut s = String::new();
        pyfmt::dumps(&Value::Object(m), &mut s);
        st.rds.run::<i64>(redis::cmd("HSET").arg(&key).arg(field).arg(s)).await.map_err(redis_fail)?;
        st.rds.run::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600)).await.map_err(redis_fail)?;
        Ok(jresp(200, json!({"ok": true})))
    } else {
        let flat: Vec<String> = st.rds.run(redis::cmd("HGETALL").arg(&key)).await.map_err(redis_fail)?;
        let mut out = Map::new();
        for ch in flat.chunks(2) {
            if ch.len() == 2 {
                let v: Value = serde_json::from_str(&ch[1]).map_err(|_| Fail::Internal)?;
                out.insert(ch[0].clone(), v);
            }
        }
        Ok(jresp(200, Value::Object(out)))
    }
}

// ---------------------------------------------------------------- dispatch
async fn dispatch(st: &Arc<State>, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().map(|s| s.to_string());
    let host = req
        .headers()
        .get("host")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| "localhost:8000".to_string());
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };
    let path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy().into_owned();
    let route_name = path.split('/').nth(1).map(|s| s.to_string()).unwrap_or_default();
    let route_name = if route_name.is_empty() { "root".to_string() } else { route_name };

    let result: Result<Resp, Fail> = match match_path(&path) {
        Some((route, methods)) => {
            if !methods.contains(&method.as_str()) {
                let mut r = detail(405, "Method Not Allowed");
                // Starlette: first partial match wins; /cart/{user} POST is declared before GET
                let allow = if methods.len() > 1 { "POST".to_string() } else { methods.join(", ") };
                r.headers.push(("allow", allow));
                Ok(r)
            } else if let Route::CartPost(u) = route {
                cart_route(st, &method, u, body).await
            } else {
                handle_route(st, route, query.clone(), body).await
            }
        }
        None => {
            let alt = if path != "/" && path.ends_with('/') { path[..path.len() - 1].to_string() } else { format!("{path}/") };
            if path != "/" && match_path(&alt).is_some() {
                let mut loc = format!("http://{host}{alt}");
                if let Some(q) = &query {
                    loc.push('?');
                    loc.push_str(q);
                }
                Ok(Resp { status: 307, ctype: "", body: vec![], headers: vec![("location", loc)] })
            } else {
                Ok(detail(404, "Not Found"))
            }
        }
    };

    let resp = match result {
        Ok(r) | Err(Fail::Resp(r)) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let mut m = st.metrics.lock().unwrap();
            match m.lat.iter_mut().find(|(k, _)| *k == route_name) {
                Some((_, d)) => {
                    d.push_back(ms);
                    if d.len() > 500 {
                        d.pop_front();
                    }
                }
                None => m.lat.push((route_name.clone(), VecDeque::from([ms]))),
            }
            *m.count.entry(route_name.clone()).or_insert(0) += 1;
            if r.status >= 500 {
                *m.errors.entry(route_name.clone()).or_insert(0) += 1;
            }
            r
        }
        Err(Fail::Internal) => {
            *st.metrics.lock().unwrap().errors.entry(route_name.clone()).or_insert(0) += 1;
            jresp(500, json!({"error": "internal error"}))
        }
    };
    let mut b = Response::builder().status(StatusCode::from_u16(resp.status).unwrap());
    if !resp.ctype.is_empty() {
        b = b.header(CONTENT_TYPE, HeaderValue::from_static(resp.ctype));
    }
    for (k, v) in resp.headers {
        if let Ok(hv) = HeaderValue::from_str(&v) {
            b = b.header(k, hv);
        }
    }
    b.body(Full::new(Bytes::from(resp.body))).unwrap()
}

#[tokio::main]
async fn main() {
    let host = env_req("DB_HOST");
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&host)
        .port(env_or("DB_PORT", "5432").parse().expect("DB_PORT"))
        .dbname(&env_req("DB_NAME"))
        .user(&env_req("DB_USER"))
        .password(env_req("DB_PASSWORD"))
        .connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env_or("DB_POOL_MAX", "10").parse().expect("DB_POOL_MAX");
    let timeout: f64 = env_or("DB_POOL_TIMEOUT", "3").parse().expect("DB_POOL_TIMEOUT");
    let st = Arc::new(State {
        pool: Pool {
            cfg: cfg.clone(),
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(vec![]),
            timeout: Duration::from_secs_f64(timeout),
        },
        rds: Rds {
            client: redis::Client::open(env_req("REDIS_URL")).expect("REDIS_URL"),
            idle: Mutex::new(vec![]),
        },
        receipts: env_or("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics { lat: vec![], count: HashMap::new(), errors: HashMap::new() }),
    });
    // pool min_size=1: open one connection in the background, retrying
    {
        let st = st.clone();
        tokio::spawn(async move {
            for _ in 0..30 {
                if let Ok(c) = connect(&st.pool.cfg).await {
                    st.pool.idle.lock().unwrap().push(c);
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    eprintln!("api started pool_max={pool_max} db_host={host}");
    loop {
        let (sock, _) = match listener.accept().await {
            Ok(x) => x,
            Err(_) => continue,
        };
        let st = st.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| {
                let st = st.clone();
                async move { Ok::<_, Infallible>(dispatch(&st, req).await) }
            });
            let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(sock), svc).await;
        });
    }
}
