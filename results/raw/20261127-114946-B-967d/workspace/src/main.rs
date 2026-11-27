use axum::body::Body;
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct Pool {
    cfg: tokio_postgres::Config,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    sem: Arc<Semaphore>,
    timeout: Duration,
}

struct Conn {
    client: Option<tokio_postgres::Client>,
    _permit: OwnedSemaphorePermit,
    pool: Arc<Pool>,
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

impl Pool {
    async fn get(self: &Arc<Self>) -> Option<Conn> {
        let this = self.clone();
        let fut = async move {
            let permit = this.sem.clone().acquire_owned().await.ok()?;
            loop {
                let cand = this.idle.lock().unwrap().pop();
                match cand {
                    Some(c) => {
                        return Some(Conn { client: Some(c), _permit: permit, pool: this.clone() })
                    }
                    None => {}
                }
                match tokio_postgres::Config::connect(&this.cfg, tokio_postgres::NoTls).await {
                    Ok((client, connection)) => {
                        tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        return Some(Conn { client: Some(client), _permit: permit, pool: this.clone() });
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        };
        tokio::time::timeout(self.timeout, fut).await.ok().flatten()
    }
}

#[derive(Default)]
struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    pool: Arc<Pool>,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

enum Fail {
    Pool,
    Cache,
    Internal,
    Resp(Response),
}

type R = Result<Response, Fail>;

fn jresp(status: u16, v: Value) -> Response {
    let mut r = Response::new(Body::from(serde_json::to_vec(&v).unwrap()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

fn detail(status: u16, msg: &str) -> Response {
    jresp(status, json!({ "detail": msg }))
}

impl State {
    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, Fail> {
        let conn = {
            let mut g = self.rconn.lock().await;
            if g.is_none() {
                match self.redis.get_multiplexed_async_connection().await {
                    Ok(c) => *g = Some(c),
                    Err(_) => return Err(Fail::Internal),
                }
            }
            g.as_ref().unwrap().clone()
        };
        let mut conn = conn;
        match cmd.query_async::<T>(&mut conn).await {
            Ok(v) => Ok(v),
            Err(e) => {
                if e.is_connection_dropped() || e.is_io_error() || e.is_connection_refusal() || e.is_timeout() || e.code().is_none() {
                    *self.rconn.lock().await = None;
                    Err(Fail::Internal)
                } else {
                    Err(Fail::Cache)
                }
            }
        }
    }
}

fn allowed(parts: &[&str]) -> Option<(&'static [&'static str], u8)> {
    match parts {
        ["health"] => Some((&["GET"], 0)),
        ["metrics"] => Some((&["GET"], 1)),
        ["products"] => Some((&["GET"], 2)),
        ["products", _] => Some((&["GET"], 3)),
        ["cart", _] => Some((&["GET", "POST"], 4)),
        ["orders"] => Some((&["POST"], 5)),
        ["orders", _, "receipt"] => Some((&["GET"], 6)),
        _ => None,
    }
}

fn query_param(q: &str, key: &str) -> Option<String> {
    let mut out = None;
    for pair in q.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().to_string();
        if dec(k) == key {
            out = Some(dec(v));
        }
    }
    out
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Null => "None".into(),
        o => o.to_string(),
    }
}

async fn handle_inner(st: &Arc<State>, method: &Method, parts: Vec<String>, query: &str, body: axum::body::Bytes) -> R {
    let refs: Vec<&str> = parts.iter().map(|s| s.as_str()).collect();
    let (methods, id) = match allowed(&refs) {
        Some(x) => x,
        None => return Ok(detail(404, "Not Found")),
    };
    if !methods.contains(&method.as_str()) {
        let mut r = detail(405, "Method Not Allowed");
        r.headers_mut().insert(header::ALLOW, HeaderValue::from_str(&(if id == 4 { "POST".to_string() } else { methods.join(", ") })).unwrap());
        return Ok(r);
    }
    match id {
        0 => Ok(jresp(200, json!({"status": "ok"}))),
        1 => {
            let mut out = Map::new();
            {
                let m = st.metrics.lock().unwrap();
                for (route, samples) in m.lat.iter() {
                    let mut s: Vec<f64> = samples.iter().cloned().collect();
                    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let rd = |x: f64| (x * 10.0).round() / 10.0;
                    let (p50, p95) = if s.is_empty() {
                        (Value::Null, Value::Null)
                    } else {
                        let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                        let i95 = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                        (json!(rd(s[s.len() / 2])), json!(rd(s[i95])))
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
            let mut err: Option<String> = None;
            for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
                match st.rcmd::<i64>(redis::cmd("LLEN").arg(key)).await {
                    Ok(n) => {
                        q.insert(k.into(), json!(n));
                    }
                    Err(_) => {
                        err = Some("redis error".into());
                        break;
                    }
                }
            }
            match err {
                Some(e) => out.insert("queue".into(), json!({ "error": e })),
                None => out.insert("queue".into(), Value::Object(q)),
            };
            Ok(jresp(200, Value::Object(out)))
        }
        2 => {
            let cat = query_param(query, "category").unwrap_or_else(|| "cat-1".into());
            let conn = st.pool.get().await.ok_or(Fail::Pool)?;
            let rows = conn
                .client
                .as_ref()
                .unwrap()
                .query("SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20", &[&cat])
                .await
                .map_err(|_| Fail::Internal)?;
            let v: Vec<Value> = rows
                .iter()
                .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
                .collect();
            Ok(jresp(200, Value::Array(v)))
        }
        3 => {
            let pid: i64 = match parts[1].trim().parse() {
                Ok(p) => p,
                Err(_) => {
                    return Ok(jresp(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": parts[1]}]}),
                    ))
                }
            };
            let conn = st.pool.get().await.ok_or(Fail::Pool)?;
            let c = conn.client.as_ref().unwrap();
            c.simple_query("SELECT pg_sleep(0.05)").await.map_err(|_| Fail::Internal)?;
            let row = c
                .query_opt("SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8", &[&pid])
                .await
                .map_err(|_| Fail::Internal)?;
            match row {
                None => Ok(detail(404, "Not Found")),
                Some(r) => Ok(jresp(
                    200,
                    json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
                )),
            }
        }
        4 => {
            let key = format!("cart:{}", parts[1]);
            if method == Method::POST {
                let b: Value = serde_json::from_slice(&body).map_err(|_| Fail::Internal)?;
                let pid = b.get("product_id").ok_or(Fail::Internal)?;
                let field = py_str(pid);
                let dumped = serde_json::to_string(&b).unwrap();
                st.rcmd::<i64>(redis::cmd("HSET").arg(&key).arg(&field).arg(&dumped)).await?;
                st.rcmd::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600)).await?;
                Ok(jresp(200, json!({"ok": true})))
            } else {
                let h: Vec<(String, String)> = st.rcmd(redis::cmd("HGETALL").arg(&key)).await?;
                let mut m = Map::new();
                for (k, v) in h {
                    m.insert(k, serde_json::from_str::<Value>(&v).map_err(|_| Fail::Internal)?);
                }
                Ok(jresp(200, Value::Object(m)))
            }
        }
        5 => {
            let b: Value = serde_json::from_slice(&body).map_err(|_| Fail::Internal)?;
            let uid = b.get("user_id").ok_or(Fail::Internal)?;
            let items = b.get("items").ok_or(Fail::Internal)?;
            let oid = uuid::Uuid::new_v4().to_string();
            let order = json!({"id": oid, "user_id": uid, "items": items});
            st.rcmd::<i64>(redis::cmd("LPUSH").arg("orders").arg(serde_json::to_string(&order).unwrap())).await?;
            Ok(jresp(202, json!({"id": oid, "status": "queued"})))
        }
        _ => {
            let oid = &parts[1];
            let path = format!("{}/{}.txt", st.receipts.trim_end_matches('/'), oid);
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(detail(404, "receipt not ready"));
            }
            let bytes = tokio::fs::read(&path).await.map_err(|_| Fail::Internal)?;
            let s = String::from_utf8(bytes).map_err(|_| Fail::Internal)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            let mut r = Response::new(Body::from(s));
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"));
            Ok(r)
        }
    }
}

async fn handle(st: Arc<State>, req: Request<hyper_body::Incoming>) -> Result<Response, std::convert::Infallible> {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let decoded = percent_decode_str(&raw_path).decode_utf8_lossy().to_string();
    let route = {
        let s = decoded.split('/').nth(1).unwrap_or("");
        if s.is_empty() { "root".to_string() } else { s.to_string() }
    };
    let body = axum::body::to_bytes(Body::new(req.into_body()), usize::MAX).await.unwrap_or_default();
    let parts: Vec<String> = decoded.split('/').skip(1).map(|s| s.to_string()).collect();
    let parts = if decoded == "/" || parts.iter().any(|p| p.is_empty()) { vec!["\u{0}".to_string()] } else { parts };
    let res = handle_inner(&st, &method, parts, &query, body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (resp, unhandled) = match res {
        Ok(r) => (r, false),
        Err(Fail::Resp(r)) => (r, false),
        Err(Fail::Pool) => {
            eprintln!("PoolTimeout: couldn't get a connection");
            (jresp(503, json!({"error": "database busy"})), false)
        }
        Err(Fail::Cache) => (jresp(500, json!({"error": "cache error"})), false),
        Err(Fail::Internal) => (jresp(500, json!({"error": "internal error"})), true),
    };
    {
        let mut m = st.metrics.lock().unwrap();
        if unhandled {
            *m.errors.entry(route).or_insert(0) += 1;
        } else {
            let d = m.lat.entry(route.clone()).or_default();
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if resp.status().as_u16() >= 500 {
                *m.errors.entry(route).or_insert(0) += 1;
            }
        }
    }
    Ok(resp)
}

mod hyper_body {
    pub use axum::body::Body as Incoming;
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&std::env::var("DB_HOST").expect("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().unwrap());
    cfg.dbname(&std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user(&std::env::var("DB_USER").expect("DB_USER"));
    cfg.password(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let max: usize = env("DB_POOL_MAX", "10").parse().unwrap();
    let pool = Arc::new(Pool {
        cfg,
        idle: Mutex::new(vec![]),
        sem: Arc::new(Semaphore::new(max)),
        timeout: Duration::from_secs_f64(env("DB_POOL_TIMEOUT", "3").parse().unwrap()),
    });
    {
        // like psycopg_pool min_size=1: keep one connection warmed, retrying in background
        let p = pool.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((client, connection)) = tokio_postgres::Config::connect(&p.cfg, tokio_postgres::NoTls).await {
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    p.idle.lock().unwrap().push(client);
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let st = Arc::new(State {
        pool,
        redis: redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).unwrap(),
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics::default()),
    });
    let app = axum::Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move { handle(st, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
