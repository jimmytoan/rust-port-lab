use axum::{
    body::Bytes,
    extract::{Path, Query, Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use deadpool_postgres::{Config, Pool, Runtime};
use redis::AsyncCommands;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    pool_max: usize,
    pool_timeout: f64,
    rds: redis::aio::ConnectionManager,
    receipts: String,
    m: Mutex<Metrics>,
}
type S = State<Arc<App>>;

fn log(level: &str, msg: String) {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    eprintln!("{:.3} {} api {}", t, level, msg);
}

fn jresp(status: u16, v: Value) -> Response {
    (
        StatusCode::from_u16(status).unwrap(),
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_string(&v).unwrap(),
    )
        .into_response()
}

enum E {
    Busy,
    Cache,
    Internal(String),
    Http(u16, &'static str),
    Raw(Response),
}
impl IntoResponse for E {
    fn into_response(self) -> Response {
        match self {
            E::Busy => jresp(503, json!({"error": "database busy"})),
            E::Cache => jresp(500, json!({"error": "cache error"})),
            E::Internal(m) => {
                log("ERROR", format!("unhandled error: {}", m));
                jresp(500, json!({"error": "internal error"}))
            }
            E::Http(c, d) => jresp(c, json!({"detail": d})),
            E::Raw(r) => r,
        }
    }
}
impl From<redis::RedisError> for E {
    fn from(e: redis::RedisError) -> E {
        if e.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError) {
            log("ERROR", format!("redis error: {}", e));
            E::Cache
        } else {
            E::Internal(e.to_string())
        }
    }
}
impl From<tokio_postgres::Error> for E {
    fn from(e: tokio_postgres::Error) -> E {
        E::Internal(e.to_string())
    }
}

async fn conn(app: &App) -> Result<deadpool_postgres::Object, E> {
    let deadline = Instant::now() + Duration::from_secs_f64(app.pool_timeout);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        match tokio::time::timeout(left, app.pool.get()).await {
            Ok(Ok(c)) => return Ok(c),
            Ok(Err(_)) => tokio::time::sleep(Duration::from_millis(100).min(left)).await,
            Err(_) => break,
        }
    }
    log(
        "ERROR",
        format!(
            "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
            app.pool_timeout, app.pool_max
        ),
    );
    Err(E::Busy)
}

async fn health() -> Response {
    jresp(200, json!({"status": "ok"}))
}

fn round1(x: f64) -> f64 {
    // round-half-even on the decimal repr, like Python's round
    let s = format!("{:.1}", x);
    s.parse().unwrap()
}

async fn metrics(State(app): S) -> Response {
    let mut out = Map::new();
    {
        let m = app.m.lock().unwrap();
        for route in &m.order {
            let mut s: Vec<f64> = m.lat[route].iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let n = s.len();
            let p95i = (n as f64 * 0.95) as usize;
            let p95 = if p95i == 0 { s[n - 1] } else { s[p95i - 1] };
            out.insert(
                route.clone(),
                json!({
                    "count": m.count.get(route).copied().unwrap_or(0),
                    "errors": m.errors.get(route).copied().unwrap_or(0),
                    "p50_ms": round1(s[n / 2]),
                    "p95_ms": round1(p95),
                }),
            );
        }
    }
    let mut r = app.rds.clone();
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
    jresp(200, Value::Object(out))
}

async fn products(
    State(app): S,
    Query(q): Query<HashMap<String, String>>,
) -> Result<Response, E> {
    let cat = q.get("category").cloned().unwrap_or_else(|| "cat-1".into());
    let c = conn(&app).await?;
    let rows = c
        .query(
            "SELECT id::bigint, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await?;
    let v: Vec<Value> = rows
        .iter()
        .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
        .collect();
    Ok(jresp(200, Value::Array(v)))
}

async fn product(State(app): S, Path(pid): Path<String>) -> Result<Response, E> {
    let id: i64 = match pid.parse::<i64>() {
        Ok(i) if !pid.starts_with(' ') => i,
        _ => {
            return Ok(jresp(
                422,
                json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
                "msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}),
            ))
        }
    };
    let c = conn(&app).await?;
    c.simple_query("SELECT pg_sleep(0.05)").await?;
    let row = c
        .query_opt(
            "SELECT id::bigint, name::text, price::float8, category::text FROM products WHERE id = $1",
            &[&id],
        )
        .await?;
    drop(c);
    match row {
        None => Err(E::Http(404, "Not Found")),
        Some(r) => Ok(jresp(
            200,
            json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1),
                   "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}),
        )),
    }
}

// Python json.dumps compatible serialization (", " / ": " separators, ensure_ascii)
fn pystr(s: &str, o: &mut String) {
    o.push('"');
    for ch in s.chars() {
        match ch {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            '\u{8}' => o.push_str("\\b"),
            '\u{c}' => o.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut b = [0u16; 2];
                for u in c.encode_utf16(&mut b) {
                    o.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => o.push(c),
        }
    }
    o.push('"');
}
fn pydump(v: &Value, o: &mut String) {
    match v {
        Value::Null => o.push_str("null"),
        Value::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => o.push_str(&n.to_string()),
        Value::String(s) => pystr(s, o),
        Value::Array(a) => {
            o.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    o.push_str(", ");
                }
                pydump(x, o);
            }
            o.push(']');
        }
        Value::Object(m) => {
            o.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    o.push_str(", ");
                }
                pystr(k, o);
                o.push_str(": ");
                pydump(x, o);
            }
            o.push('}');
        }
    }
}
fn pystr_of(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => s.clone(),
        other => {
            let mut s = String::new();
            pydump(other, &mut s);
            s
        }
    }
}

fn parse_body(b: &Bytes) -> Result<Value, E> {
    serde_json::from_slice(b).map_err(|e| E::Internal(e.to_string()))
}
fn key<'a>(v: &'a Value, k: &str) -> Result<&'a Value, E> {
    v.as_object()
        .and_then(|m| m.get(k))
        .ok_or_else(|| E::Internal(format!("KeyError: {}", k)))
}

async fn add_to_cart(State(app): S, Path(user): Path<String>, body: Bytes) -> Result<Response, E> {
    let b = parse_body(&body)?;
    let pid = pystr_of(key(&b, "product_id")?);
    let mut s = String::new();
    pydump(&b, &mut s);
    let mut r = app.rds.clone();
    let name = format!("cart:{}", user);
    let _: () = r.hset(&name, pid, s).await?;
    let _: () = r.expire(&name, 3600).await?;
    Ok(jresp(200, json!({"ok": true})))
}

async fn get_cart(State(app): S, Path(user): Path<String>) -> Result<Response, E> {
    let mut r = app.rds.clone();
    let h: Vec<(String, String)> = {
        let m: Vec<(String, String)> = redis::cmd("HGETALL")
            .arg(format!("cart:{}", user))
            .query_async(&mut r)
            .await?;
        m
    };
    let mut out = Map::new();
    for (k, v) in h {
        out.insert(k, serde_json::from_str(&v).map_err(|e| E::Internal(e.to_string()))?);
    }
    Ok(jresp(200, Value::Object(out)))
}

async fn create_order(State(app): S, body: Bytes) -> Result<Response, E> {
    let b = parse_body(&body)?;
    let uid = key(&b, "user_id")?.clone();
    let items = key(&b, "items")?.clone();
    let id = uuid::Uuid::new_v4().to_string();
    let mut order = Map::new();
    order.insert("id".into(), Value::String(id.clone()));
    order.insert("user_id".into(), uid);
    order.insert("items".into(), items);
    let mut s = String::new();
    pydump(&Value::Object(order), &mut s);
    let mut r = app.rds.clone();
    let _: () = r.lpush("orders", s).await?;
    Ok(jresp(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(State(app): S, Path(oid): Path<String>) -> Result<Response, E> {
    let path = std::path::Path::new(&app.receipts).join(format!("{}.txt", oid));
    if !path.exists() {
        return Err(E::Http(404, "receipt not ready"));
    }
    let s = tokio::fs::read_to_string(&path)
        .await
        .map_err(|e| E::Internal(e.to_string()))?;
    Ok((
        [(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; charset=utf-8"))],
        s,
    )
        .into_response())
}

async fn mw(State(app): S, req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let route = match path.split('/').nth(1) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => "root".to_string(),
    };
    let start = Instant::now();
    let resp = next.run(req).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let status = resp.status().as_u16();
    {
        let mut m = app.m.lock().unwrap();
        if !m.lat.contains_key(&route) {
            m.order.push(route.clone());
        }
        let d = m.lat.entry(route.clone()).or_default();
        if d.len() >= 500 {
            d.pop_front();
        }
        d.push_back(ms);
        *m.count.entry(route.clone()).or_default() += 1;
        if status >= 500 {
            *m.errors.entry(route.clone()).or_default() += 1;
        }
    }
    log("INFO", format!("{} {} {} {:.0}ms", method, path, status, ms));
    resp
}

async fn not_found() -> Response {
    jresp(404, json!({"detail": "Not Found"}))
}
async fn not_allowed() -> Response {
    jresp(405, json!({"detail": "Method Not Allowed"}))
}

fn env(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {}", k))
}
fn envd(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() {
    let pool_max: usize = envd("DB_POOL_MAX", "10").parse().unwrap();
    let pool_timeout: f64 = envd("DB_POOL_TIMEOUT", "3").parse().unwrap();
    let mut cfg = Config::new();
    cfg.host = Some(env("DB_HOST"));
    cfg.port = Some(envd("DB_PORT", "5432").parse().unwrap());
    cfg.dbname = Some(env("DB_NAME"));
    cfg.user = Some(env("DB_USER"));
    cfg.password = Some(env("DB_PASSWORD"));
    cfg.connect_timeout = Some(Duration::from_secs(2));
    cfg.pool = Some(deadpool_postgres::PoolConfig::new(pool_max));
    let pool = cfg
        .create_pool(Some(Runtime::Tokio1), tokio_postgres::NoTls)
        .unwrap();
    let client = redis::Client::open(env("REDIS_URL")).unwrap();
    let rds = loop {
        match redis::aio::ConnectionManager::new(client.clone()).await {
            Ok(c) => break c,
            Err(e) => {
                log("ERROR", format!("redis connect failed: {}", e));
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    let app = Arc::new(App {
        pool,
        pool_max,
        pool_timeout,
        rds,
        receipts: envd("RECEIPTS_DIR", "/data/receipts"),
        m: Mutex::new(Metrics {
            order: vec![],
            lat: HashMap::new(),
            count: HashMap::new(),
            errors: HashMap::new(),
        }),
    });
    log("INFO", format!("api started pool_max={} db_host={}", pool_max, env("DB_HOST")));
    let router = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/products", get(products))
        .route("/products/{pid}", get(product))
        .route("/cart/{user}", get(get_cart).post(add_to_cart))
        .route("/orders", axum::routing::post(create_order))
        .route("/orders/{oid}/receipt", get(receipt))
        .fallback(not_found)
        .method_not_allowed_fallback(not_allowed)
        .layer(middleware::from_fn_with_state(app.clone(), mw))
        .with_state(app);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}
