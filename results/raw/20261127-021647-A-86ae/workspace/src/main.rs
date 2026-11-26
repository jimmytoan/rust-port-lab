use axum::{
    body::Bytes,
    extract::{Path, Query, Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use deadpool_postgres::{Pool, PoolError, Runtime};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AMutex;

#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    pool_max: usize,
    pool_timeout: Duration,
    receipts: String,
    redis: redis::Client,
    conn: AMutex<Option<redis::aio::MultiplexedConnection>>,
    m: Mutex<Metrics>,
}
type S = State<Arc<App>>;

#[derive(Clone)]
struct Unhandled;

enum Err {
    Busy,
    Cache,
    Internal(String),
    Http(StatusCode, Value),
}

impl IntoResponse for Err {
    fn into_response(self) -> Response {
        match self {
            Err::Busy => (StatusCode::SERVICE_UNAVAILABLE, jr(json!({"error":"database busy"}))).into_response(),
            Err::Cache => (StatusCode::INTERNAL_SERVER_ERROR, jr(json!({"error":"cache error"}))).into_response(),
            Err::Http(c, v) => (c, jr(v)).into_response(),
            Err::Internal(e) => {
                log("ERROR", &format!("unhandled error: {e}"));
                let mut r = (StatusCode::INTERNAL_SERVER_ERROR, jr(json!({"error":"internal error"}))).into_response();
                r.extensions_mut().insert(Unhandled);
                r
            }
        }
    }
}

fn jr(v: Value) -> ([(header::HeaderName, &'static str); 1], String) {
    ([(header::CONTENT_TYPE, "application/json")], v.to_string())
}

fn log(level: &str, msg: &str) {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    eprintln!("{}.{:03} {} api {}", t.as_secs(), t.subsec_millis(), level, msg);
}

fn ierr<E: std::fmt::Display>(e: E) -> Err {
    Err::Internal(e.to_string())
}

fn rerr(e: redis::RedisError) -> Err {
    let server = match e.code() {
        Some(c) => c != "READONLY" && c != "LOADING" && c != "NOAUTH",
        None => false,
    };
    if server {
        log("ERROR", &format!("redis error: {e}"));
        Err::Cache
    } else {
        Err::Internal(e.to_string())
    }
}

async fn rconn(a: &App) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
    let mut g = a.conn.lock().await;
    if let Some(c) = g.as_ref() {
        return Ok(c.clone());
    }
    let c = a.redis.get_multiplexed_async_connection().await?;
    *g = Some(c.clone());
    Ok(c)
}

async fn rcmd<T: redis::FromRedisValue>(a: &App, cmd: redis::Cmd) -> Result<T, redis::RedisError> {
    let mut c = rconn(a).await?;
    let r = cmd.query_async(&mut c).await;
    if let Err(e) = &r {
        if e.is_io_error() || e.is_connection_dropped() {
            *a.conn.lock().await = None;
        }
    }
    r
}

async fn getconn(a: &App) -> Result<deadpool_postgres::Object, Err> {
    let start = Instant::now();
    match a.pool.get().await {
        Ok(c) => Ok(c),
        Err(e) => {
            if !matches!(e, PoolError::Timeout(_)) {
                let el = start.elapsed();
                if el < a.pool_timeout {
                    tokio::time::sleep(a.pool_timeout - el).await;
                }
            }
            log("ERROR", &format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", a.pool_timeout.as_secs_f64(), a.pool_max));
            Err(Err::Busy)
        }
    }
}

// --- python-compatible json.dumps ---
fn py_dumps(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => py_str(s, out),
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
                py_str(k, out);
                out.push_str(": ");
                py_dumps(x, out);
            }
            out.push('}');
        }
    }
}
fn py_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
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
fn dumps(v: &Value) -> String {
    let mut s = String::new();
    py_dumps(v, &mut s);
    s
}

fn py_str_of(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        other => dumps(other).replace("null", "None").replace("true", "True").replace("false", "False"),
    }
}

fn parse_body(b: &Bytes) -> Result<Value, Err> {
    serde_json::from_slice(b).map_err(ierr)
}
fn key<'a>(v: &'a Value, k: &str) -> Result<&'a Value, Err> {
    match v {
        Value::Object(m) => m.get(k).ok_or_else(|| Err::Internal(format!("KeyError: '{k}'"))),
        _ => Err(Err::Internal("TypeError".into())),
    }
}

// --- handlers ---
async fn health() -> Response {
    jr(json!({"status":"ok"})).into_response()
}

async fn metrics(State(a): S) -> Response {
    let mut out = Map::new();
    {
        let m = a.m.lock().unwrap();
        for r in &m.order {
            let mut s: Vec<f64> = m.lat[r].iter().cloned().collect();
            s.sort_by(|x, y| x.partial_cmp(y).unwrap());
            let n = s.len() as isize;
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let i95 = {
                let i = (s.len() as f64 * 0.95) as isize - 1;
                if i < 0 { i + n } else { i }
            };
            out.insert(
                r.clone(),
                json!({
                    "count": m.count.get(r).copied().unwrap_or(0),
                    "errors": m.errors.get(r).copied().unwrap_or(0),
                    "p50_ms": r1(s[s.len() / 2]),
                    "p95_ms": r1(s[i95 as usize]),
                }),
            );
        }
    }
    let q = async {
        let mut d = Map::new();
        for (k, l) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
            let v: i64 = rcmd(&a, redis::cmd("LLEN").arg(l).clone()).await?;
            d.insert(k.to_string(), json!(v));
        }
        Ok::<_, redis::RedisError>(d)
    }
    .await;
    out.insert(
        "queue".into(),
        match q {
            Ok(d) => Value::Object(d),
            Err(e) => json!({"error": e.to_string()}),
        },
    );
    jr(Value::Object(out)).into_response()
}

async fn products(State(a): S, Query(q): Query<HashMap<String, String>>) -> Result<Response, Err> {
    let cat = q.get("category").cloned().unwrap_or_else(|| "cat-1".into());
    let c = getconn(&a).await?;
    let rows = c
        .query(
            "SELECT id, name, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await
        .map_err(ierr)?;
    let mut arr = vec![];
    for r in rows {
        let id: Value = id_val(&r)?;
        let name: String = r.try_get(1).map_err(ierr)?;
        let price: f64 = r.try_get(2).map_err(ierr)?;
        arr.push(json!({"id": id, "name": name, "price": price}));
    }
    Ok(jr(Value::Array(arr)).into_response())
}

fn id_val(r: &tokio_postgres::Row) -> Result<Value, Err> {
    if let Ok(v) = r.try_get::<_, i32>(0) {
        return Ok(json!(v));
    }
    if let Ok(v) = r.try_get::<_, i64>(0) {
        return Ok(json!(v));
    }
    Err(Err::Internal("unsupported id type".into()))
}

async fn product(State(a): S, Path(pid): Path<String>) -> Result<Response, Err> {
    let n: i128 = match pid.trim().parse::<i128>() {
        Ok(n) => n,
        Result::Err(_) => {
            return Err(Err::Http(
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({"detail":[{"type":"int_parsing","loc":["path","pid"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}),
            ))
        }
    };
    let c = getconn(&a).await?;
    c.execute("SELECT pg_sleep(0.05)", &[]).await.map_err(ierr)?;
    let row = if n >= i64::MIN as i128 && n <= i64::MAX as i128 {
        c.query_opt("SELECT id, name, price::float8, category FROM products WHERE id = $1::int8", &[&(n as i64)])
            .await
            .map_err(ierr)?
    } else {
        None
    };
    drop(c);
    let Some(r) = row else {
        return Err(Err::Http(StatusCode::NOT_FOUND, json!({"detail":"Not Found"})));
    };
    let name: String = r.try_get(1).map_err(ierr)?;
    let price: f64 = r.try_get(2).map_err(ierr)?;
    let cat: String = r.try_get(3).map_err(ierr)?;
    Ok(jr(json!({"id": id_val(&r)?, "name": name, "price": price, "category": cat})).into_response())
}

async fn add_to_cart(State(a): S, Path(user): Path<String>, body: Bytes) -> Result<Response, Err> {
    let body = parse_body(&body)?;
    let pid = py_str_of(key(&body, "product_id")?);
    let k = format!("cart:{user}");
    let _: i64 = rcmd(&a, redis::cmd("HSET").arg(&k).arg(pid).arg(dumps(&body)).clone()).await.map_err(rerr)?;
    let _: i64 = rcmd(&a, redis::cmd("EXPIRE").arg(&k).arg(3600).clone()).await.map_err(rerr)?;
    Ok(jr(json!({"ok":true})).into_response())
}

async fn get_cart(State(a): S, Path(user): Path<String>) -> Result<Response, Err> {
    let kv: Vec<(String, String)> = rcmd(&a, redis::cmd("HGETALL").arg(format!("cart:{user}")).clone()).await.map_err(rerr)?;
    let mut m = Map::new();
    for (k, v) in kv {
        m.insert(k, serde_json::from_str::<Value>(&v).map_err(ierr)?);
    }
    Ok(jr(Value::Object(m)).into_response())
}

async fn create_order(State(a): S, body: Bytes) -> Result<Response, Err> {
    let body = parse_body(&body)?;
    let id = uuid::Uuid::new_v4().to_string();
    let user = key(&body, "user_id")?.clone();
    let items = key(&body, "items")?.clone();
    let mut o = Map::new();
    o.insert("id".into(), json!(id));
    o.insert("user_id".into(), user);
    o.insert("items".into(), items);
    let _: i64 = rcmd(&a, redis::cmd("LPUSH").arg("orders").arg(dumps(&Value::Object(o))).clone()).await.map_err(rerr)?;
    let mut r = jr(json!({"id": id, "status": "queued"})).into_response();
    *r.status_mut() = StatusCode::ACCEPTED;
    Ok(r)
}

async fn receipt(State(a): S, Path(oid): Path<String>) -> Result<Response, Err> {
    let path = std::path::Path::new(&a.receipts).join(format!("{oid}.txt"));
    if !path.exists() {
        return Err(Err::Http(StatusCode::NOT_FOUND, json!({"detail":"receipt not ready"})));
    }
    let s = tokio::fs::read_to_string(&path).await.map_err(ierr)?;
    Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], s).into_response())
}

async fn fallback(req: Request) -> Response {
    let _ = req;
    (StatusCode::NOT_FOUND, jr(json!({"detail":"Not Found"}))).into_response()
}

async fn mw(State(a): S, req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let route = match path.split('/').nth(1) {
        Some("") | None => "root".to_string(),
        Some(s) => s.to_string(),
    };
    let start = Instant::now();
    let mut resp = next.run(req).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut m = a.m.lock().unwrap();
    if resp.extensions_mut().remove::<Unhandled>().is_some() {
        *m.errors.entry(route).or_insert(0) += 1;
        return resp;
    }
    if !m.lat.contains_key(&route) {
        m.order.push(route.clone());
    }
    let l = m.lat.entry(route.clone()).or_default();
    if l.len() >= 500 {
        l.pop_front();
    }
    l.push_back(ms);
    *m.count.entry(route.clone()).or_insert(0) += 1;
    if resp.status().as_u16() >= 500 {
        *m.errors.entry(route).or_insert(0) += 1;
    }
    log("INFO", &format!("{} {} {} {:.0}ms", method, path, resp.status().as_u16(), ms));
    resp
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let host = std::env::var("DB_HOST").expect("DB_HOST");
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap();
    let pool_timeout = Duration::from_secs_f64(env("DB_POOL_TIMEOUT", "3").parse().unwrap());
    let mut cfg = deadpool_postgres::Config::new();
    cfg.host = Some(host.clone());
    cfg.port = Some(env("DB_PORT", "5432").parse().unwrap());
    cfg.dbname = Some(std::env::var("DB_NAME").expect("DB_NAME"));
    cfg.user = Some(std::env::var("DB_USER").expect("DB_USER"));
    cfg.password = Some(std::env::var("DB_PASSWORD").expect("DB_PASSWORD"));
    cfg.connect_timeout = Some(Duration::from_secs(2));
    cfg.manager = Some(deadpool_postgres::ManagerConfig { recycling_method: deadpool_postgres::RecyclingMethod::Fast });
    cfg.pool = Some(deadpool_postgres::PoolConfig {
        max_size: pool_max,
        timeouts: deadpool_postgres::Timeouts { wait: Some(pool_timeout), create: Some(Duration::from_secs(2)), recycle: Some(Duration::from_secs(2)) },
        ..Default::default()
    });
    let pool = cfg.create_pool(Some(Runtime::Tokio1), tokio_postgres::NoTls).expect("pool");
    let redis = redis::Client::open(std::env::var("REDIS_URL").expect("REDIS_URL")).expect("redis url");
    let app = Arc::new(App {
        pool,
        pool_max,
        pool_timeout,
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        redis,
        conn: AMutex::new(None),
        m: Mutex::new(Metrics::default()),
    });
    log("INFO", &format!("api started pool_max={pool_max} db_host={host}"));
    let router = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/products", get(products))
        .route("/products/:pid", get(product))
        .route("/cart/:user", get(get_cart).post(add_to_cart))
        .route("/orders", axum::routing::post(create_order))
        .route("/orders/:oid/receipt", get(receipt))
        .fallback(fallback)
        .layer(middleware::from_fn_with_state(app.clone(), mw))
        .with_state(app);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
