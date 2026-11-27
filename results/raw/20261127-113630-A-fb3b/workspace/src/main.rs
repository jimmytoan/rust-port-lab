use axum::{
    body::Body,
    extract::{Path, Query, Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Timeouts};
use redis::aio::ConnectionManager;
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
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<ConnectionManager>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}
type S = Arc<App>;

fn log(level: &str, msg: String) {
    eprintln!("{} {} api {}", chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f"), level, msg);
}

enum E {
    Busy,
    Redis(String),
    Internal(String),
    Resp(Response),
}
impl From<redis::RedisError> for E {
    fn from(e: redis::RedisError) -> E {
        if e.kind() == redis::ErrorKind::ResponseError {
            E::Redis(e.to_string())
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
fn jr(code: u16, v: Value) -> Response {
    (
        StatusCode::from_u16(code).unwrap(),
        [(header::CONTENT_TYPE, "application/json")],
        v.to_string(),
    )
        .into_response()
}
fn detail(code: u16, m: &str) -> E {
    E::Resp(jr(code, json!({ "detail": m })))
}
impl IntoResponse for E {
    fn into_response(self) -> Response {
        match self {
            E::Busy => jr(503, json!({"error":"database busy"})),
            E::Redis(m) => {
                log("ERROR", format!("redis error: {m}"));
                jr(500, json!({"error":"cache error"}))
            }
            E::Internal(m) => {
                log("ERROR", format!("unhandled error: {m}"));
                jr(500, json!({"error":"internal error"}))
            }
            E::Resp(r) => r,
        }
    }
}
type R<T = Response> = Result<T, E>;

// Python json.dumps compatible (ensure_ascii, ", " and ": " separators)
fn dumps(v: &Value, out: &mut String) {
    match v {
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dumps(x, out);
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                dstr(k, out);
                out.push_str(": ");
                dumps(x, out);
            }
            out.push('}');
        }
        Value::String(s) => dstr(s, out),
        other => out.push_str(&other.to_string()),
    }
}
fn dstr(s: &str, out: &mut String) {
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
fn dump(v: &Value) -> String {
    let mut s = String::new();
    dumps(v, &mut s);
    s
}

fn body_json(b: &[u8]) -> R<Value> {
    serde_json::from_slice(b).map_err(|e| E::Internal(e.to_string()))
}

async fn rc(s: &S) -> R<ConnectionManager> {
    let mut g = s.rconn.lock().await;
    if let Some(c) = &*g {
        return Ok(c.clone());
    }
    let c = ConnectionManager::new(s.redis.clone()).await?;
    *g = Some(c.clone());
    Ok(c)
}

async fn dbconn(s: &S) -> R<deadpool_postgres::Object> {
    let start = Instant::now();
    let total = Duration::from_secs_f64(s.pool_timeout);
    loop {
        let left = total.saturating_sub(start.elapsed());
        if left.is_zero() {
            log("ERROR", format!("PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})", s.pool_timeout, s.pool_max));
            return Err(E::Busy);
        }
        match tokio::time::timeout(left, s.pool.get()).await {
            Ok(Ok(c)) => return Ok(c),
            Ok(Err(deadpool_postgres::PoolError::Timeout(_))) | Err(_) => continue,
            Ok(Err(_)) => tokio::time::sleep(Duration::from_millis(100).min(left)).await,
        }
    }
}

async fn health() -> Response {
    jr(200, json!({"status":"ok"}))
}

async fn metrics(State(s): State<S>) -> R {
    let mut out = Map::new();
    {
        let m = s.metrics.lock().unwrap();
        for r in &m.order {
            let mut v: Vec<f64> = m.lat[r].iter().cloned().collect();
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| json!((x * 10.0).round() / 10.0);
            let (p50, p95) = if v.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i = (v.len() as f64 * 0.95) as i64 - 1;
                let i = if i < 0 { (v.len() as i64 + i) as usize } else { i as usize };
                (r1(v[v.len() / 2]), r1(v[i]))
            };
            out.insert(r.clone(), json!({"count": m.count.get(r).unwrap_or(&0), "errors": m.errors.get(r).unwrap_or(&0), "p50_ms": p50, "p95_ms": p95}));
        }
    }
    let q = async {
        let mut c = rc(&s).await.map_err(|_| "redis unavailable".to_string())?;
        let a: i64 = redis::cmd("LLEN").arg("orders").query_async(&mut c).await.map_err(|e: redis::RedisError| e.to_string())?;
        let b: i64 = redis::cmd("LLEN").arg("orders:processing").query_async(&mut c).await.map_err(|e: redis::RedisError| e.to_string())?;
        let f: i64 = redis::cmd("LLEN").arg("orders:failed").query_async(&mut c).await.map_err(|e: redis::RedisError| e.to_string())?;
        Ok::<_, String>(json!({"orders_pending":a,"orders_processing":b,"orders_failed":f}))
    }
    .await;
    out.insert("queue".into(), q.unwrap_or_else(|e| json!({ "error": e })));
    Ok(jr(200, Value::Object(out)))
}

async fn products(State(s): State<S>, Query(q): Query<HashMap<String, String>>) -> R {
    let cat = q.get("category").cloned().unwrap_or("cat-1".into());
    let c = dbconn(&s).await?;
    let rows = c
        .query(
            "SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await?;
    let v: Vec<Value> = rows
        .iter()
        .map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2)}))
        .collect();
    Ok(jr(200, Value::Array(v)))
}

async fn product(State(s): State<S>, Path(pid): Path<String>) -> R {
    let id: i128 = match pid.trim().parse() {
        Ok(i) => i,
        Err(_) => {
            return Err(E::Resp(jr(422, json!({"detail":[{"type":"int_parsing","loc":["path","pid"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}))))
        }
    };
    let c = dbconn(&s).await?;
    c.execute("SELECT pg_sleep(0.05)", &[]).await?;
    let id: i64 = match i64::try_from(id) {
        Ok(i) => i,
        Err(_) => return Err(detail(404, "Not Found")),
    };
    let row = c
        .query_opt(
            "SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1",
            &[&id],
        )
        .await?;
    drop(c);
    match row {
        None => Err(detail(404, "Not Found")),
        Some(r) => Ok(jr(200, json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, f64>(2), "category": r.get::<_, String>(3)}))),
    }
}

async fn add_to_cart(State(s): State<S>, Path(user): Path<String>, body: axum::body::Bytes) -> R {
    let b = body_json(&body)?;
    let pid = match b.as_object().and_then(|o| o.get("product_id")) {
        Some(Value::String(x)) => x.clone(),
        Some(Value::Bool(x)) => (if *x { "True" } else { "False" }).into(),
        Some(Value::Null) => "None".into(),
        Some(v @ Value::Number(_)) => v.to_string(),
        Some(v) => dump(v),
        None => return Err(E::Internal("KeyError product_id".into())),
    };
    let mut c = rc(&s).await?;
    let key = format!("cart:{user}");
    let _: i64 = redis::cmd("HSET").arg(&key).arg(pid).arg(dump(&b)).query_async(&mut c).await?;
    let _: i64 = redis::cmd("EXPIRE").arg(&key).arg(3600).query_async(&mut c).await?;
    Ok(jr(200, json!({"ok":true})))
}

async fn get_cart(State(s): State<S>, Path(user): Path<String>) -> R {
    let mut c = rc(&s).await?;
    let h: Vec<(String, String)> = redis::cmd("HGETALL").arg(format!("cart:{user}")).query_async(&mut c).await?;
    let mut m = Map::new();
    for (k, v) in h {
        m.insert(k, body_json(v.as_bytes())?);
    }
    Ok(jr(200, Value::Object(m)))
}

async fn create_order(State(s): State<S>, body: axum::body::Bytes) -> R {
    let b = body_json(&body)?;
    let o = b.as_object().ok_or_else(|| E::Internal("not object".into()))?;
    let (u, i) = match (o.get("user_id"), o.get("items")) {
        (Some(u), Some(i)) => (u.clone(), i.clone()),
        _ => return Err(E::Internal("KeyError".into())),
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": u, "items": i});
    let mut c = rc(&s).await?;
    let _: i64 = redis::cmd("LPUSH").arg("orders").arg(dump(&order)).query_async(&mut c).await?;
    Ok(jr(202, json!({"id": id, "status": "queued"})))
}

async fn receipt(State(s): State<S>, Path(oid): Path<String>) -> R {
    let path = std::path::Path::new(&s.receipts).join(format!("{oid}.txt"));
    if !path.exists() {
        return Err(detail(404, "receipt not ready"));
    }
    let t = tokio::fs::read(&path).await.map_err(|e| E::Internal(e.to_string()))?;
    let t = String::from_utf8(t).map_err(|e| E::Internal(e.to_string()))?;
    Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], t).into_response())
}

async fn mw(State(s): State<S>, req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().to_string();
    let route = path.split('/').nth(1).filter(|x| !x.is_empty()).unwrap_or("root").to_string();
    let start = Instant::now();
    let mut resp = next.run(req).await;
    if resp.status() == StatusCode::NOT_FOUND && resp.headers().get(header::CONTENT_TYPE).is_none() {
        resp = jr(404, json!({"detail":"Not Found"}));
    } else if resp.status() == StatusCode::METHOD_NOT_ALLOWED && resp.headers().get(header::CONTENT_TYPE).is_none() {
        let allow = resp.headers().get(header::ALLOW).cloned();
        resp = jr(405, json!({"detail":"Method Not Allowed"}));
        if let Some(a) = allow {
            resp.headers_mut().insert(header::ALLOW, a);
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let code = resp.status().as_u16();
    {
        let mut m = s.metrics.lock().unwrap();
        if !m.lat.contains_key(&route) {
            m.order.push(route.clone());
        }
        let l = m.lat.entry(route.clone()).or_default();
        if l.len() >= 500 {
            l.pop_front();
        }
        l.push_back(ms);
        *m.count.entry(route.clone()).or_default() += 1;
        if code >= 500 {
            *m.errors.entry(route.clone()).or_default() += 1;
        }
    }
    log("INFO", format!("{method} {path} {code} {ms:.0}ms"));
    let _ = Body::empty;
    resp
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or(d.into())
}

#[tokio::main]
async fn main() {
    let req = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("missing {k}"));
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&req("DB_HOST"));
    cfg.port(env("DB_PORT", "5432").parse().unwrap());
    cfg.dbname(&req("DB_NAME"));
    cfg.user(&req("DB_USER"));
    cfg.password(req("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap();
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap();
    let mgr = Manager::from_config(
        cfg,
        tokio_postgres::NoTls,
        ManagerConfig { recycling_method: RecyclingMethod::Fast },
    );
    let pool = Pool::builder(mgr)
        .max_size(pool_max)
        .timeouts(Timeouts { wait: Some(Duration::from_secs_f64(pool_timeout)), create: Some(Duration::from_secs(2)), recycle: Some(Duration::from_secs(2)) })
        .runtime(deadpool_postgres::Runtime::Tokio1)
        .build()
        .unwrap();
    let redis = redis::Client::open(req("REDIS_URL")).unwrap();
    let s = Arc::new(App {
        pool,
        pool_max,
        pool_timeout,
        redis,
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics { order: vec![], lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });
    log("INFO", format!("api started pool_max={} db_host={}", pool_max, req("DB_HOST")));
    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/products", get(products))
        .route("/products/:pid", get(product))
        .route("/cart/:user", get(get_cart).post(add_to_cart))
        .route("/orders", axum::routing::post(create_order))
        .route("/orders/:oid/receipt", get(receipt))
        .layer(middleware::from_fn_with_state(s.clone(), mw))
        .with_state(s);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
