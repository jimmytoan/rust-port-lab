use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderValue, Method, Request, Response, StatusCode};
use axum::Router;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio_postgres::{Client, NoTls};

enum Fail {
    PoolTimeout,
    Cache,
    Internal,
}

struct State {
    pg_cfg: tokio_postgres::Config,
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<Client>>,
    pool_timeout: f64,
    pool_max: usize,
    redis: redis::Client,
    receipts: String,
    lat: Mutex<HashMap<String, VecDeque<f64>>>,
    count: Mutex<HashMap<String, u64>>,
    errors: Mutex<HashMap<String, u64>>,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

async fn connect(cfg: &tokio_postgres::Config) -> Result<Client, tokio_postgres::Error> {
    let (c, conn) = cfg.connect(NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}

impl State {
    async fn checkout(&self) -> Result<(tokio::sync::OwnedSemaphorePermit, Client), Fail> {
        let deadline = Instant::now() + Duration::from_secs_f64(self.pool_timeout);
        let permit = match tokio::time::timeout(
            Duration::from_secs_f64(self.pool_timeout),
            self.sem.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(p)) => p,
            _ => return Err(Fail::PoolTimeout),
        };
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok((permit, c));
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(Fail::PoolTimeout);
            }
            match tokio::time::timeout(deadline - now, connect(&self.pg_cfg)).await {
                Ok(Ok(c)) => return Ok((permit, c)),
                Ok(Err(_)) => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(_) => return Err(Fail::PoolTimeout),
            }
        }
    }
    fn giveback(&self, c: Client) {
        if !c.is_closed() {
            self.idle.lock().unwrap().push(c);
        }
    }
    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        self.redis.get_multiplexed_async_connection().await
    }
}

fn rerr(e: redis::RedisError) -> Fail {
    let is_server = e.code().is_some() && !e.is_connection_dropped() && !e.is_io_error();
    if is_server && e.code() != Some("LOADING") {
        eprintln!("redis error: {}", e);
        Fail::Cache
    } else {
        Fail::Internal
    }
}

fn pyfloat(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    let s = format!("{:?}", f);
    s
}

fn pystr(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        _ => pyrepr(v),
    }
}

fn pyrepr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if n.is_f64() {
                pyfloat(n.as_f64().unwrap())
            } else {
                n.to_string()
            }
        }
        Value::String(s) => {
            let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
            let mut o = String::new();
            o.push(q);
            for ch in s.chars() {
                match ch {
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
        Value::Array(a) => format!("[{}]", a.iter().map(pyrepr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{}: {}", pyrepr(&Value::String(k.clone())), pyrepr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn resp(status: u16, ctype: &str, body: String) -> Response<Body> {
    let mut r = Response::new(Body::from(body));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_str(ctype).unwrap());
    r
}

fn jr(status: u16, v: Value) -> Response<Body> {
    resp(status, "application/json", v.to_string())
}

fn parse_pid(s: &str) -> Option<Option<i64>> {
    // Some(None): valid int outside i64; None: invalid
    let t = s.trim();
    let try_int = |t: &str| -> Option<Option<i64>> {
        let digits = t.strip_prefix(['+', '-']).unwrap_or(t);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some(t.parse::<i64>().ok())
    };
    if let Some(r) = try_int(t) {
        return Some(r);
    }
    if let Ok(f) = t.parse::<f64>() {
        if f.is_finite() && f.fract() == 0.0 && !t.to_lowercase().contains("inf") && !t.to_lowercase().contains("nan") {
            if f.abs() < 9.2e18 {
                return Some(Some(f as i64));
            }
            return Some(None);
        }
    }
    None
}

fn parse_json_obj(body: &[u8]) -> Result<Map<String, Value>, Fail> {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(m)) => Ok(m),
        _ => Err(Fail::Internal),
    }
}

async fn handle_route(st: &Arc<State>, method: &Method, segs: &[&str], query: &str, body: Vec<u8>) -> Result<Response<Body>, Fail> {
    let m = method.as_str();
    let allowed: &[&str];
    match segs {
        ["health"] => {
            allowed = &["GET"];
            if m == "GET" {
                return Ok(jr(200, json!({"status": "ok"})));
            }
        }
        ["metrics"] => {
            allowed = &["GET"];
            if m == "GET" {
                return Ok(jr(200, metrics(st).await));
            }
        }
        ["products"] => {
            allowed = &["GET"];
            if m == "GET" {
                let mut cat = "cat-1".to_string();
                for (k, v) in form_urlencoded::parse(query.as_bytes()) {
                    if k == "category" {
                        cat = v.into_owned();
                    }
                }
                let (permit, c) = st.checkout().await?;
                let rows = c
                    .query(
                        "SELECT id::bigint, name, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20",
                        &[&cat],
                    )
                    .await;
                let rows = match rows {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("db error: {}", e);
                        drop(permit);
                        return Err(Fail::Internal);
                    }
                };
                st.giveback(c);
                drop(permit);
                let out: Vec<Value> = rows
                    .iter()
                    .map(|r| {
                        let id: i64 = r.get(0);
                        let name: Option<String> = r.get(1);
                        let price: Option<String> = r.get(2);
                        json!({"id": id, "name": name, "price": price.and_then(|p| p.parse::<f64>().ok())})
                    })
                    .collect();
                return Ok(jr(200, Value::Array(out)));
            }
        }
        ["products", pid] => {
            allowed = &["GET"];
            if m == "GET" {
                let id = match parse_pid(pid) {
                    Some(i) => i,
                    None => {
                        return Ok(jr(
                            422,
                            json!({"detail":[{"type":"int_parsing","loc":["path","pid"],
                            "msg":"Input should be a valid integer, unable to parse string as an integer","input":pid}]}),
                        ))
                    }
                };
                let (permit, c) = st.checkout().await?;
                let res: Result<Option<tokio_postgres::Row>, tokio_postgres::Error> = async {
                    c.simple_query("SELECT pg_sleep(0.05)").await?;
                    match id {
                        Some(id) => c
                            .query_opt(
                                "SELECT id::bigint, name, price::text, category FROM products WHERE id = $1::bigint",
                                &[&id],
                            )
                            .await,
                        None => Ok(None),
                    }
                }
                .await;
                let row = match res {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("db error: {}", e);
                        drop(permit);
                        return Err(Fail::Internal);
                    }
                };
                st.giveback(c);
                drop(permit);
                return Ok(match row {
                    None => jr(404, json!({"detail": "Not Found"})),
                    Some(r) => {
                        let id: i64 = r.get(0);
                        let name: Option<String> = r.get(1);
                        let price: Option<String> = r.get(2);
                        let cat: Option<String> = r.get(3);
                        jr(
                            200,
                            json!({"id": id, "name": name, "price": price.and_then(|p| p.parse::<f64>().ok()), "category": cat}),
                        )
                    }
                });
            }
        }
        ["cart", user] => {
            allowed = &["POST"];
            if m == "POST" {
                let b = parse_json_obj(&body)?;
                let pidv = b.get("product_id").ok_or(Fail::Internal)?;
                let field = pystr(pidv);
                let val = Value::Object(b.clone()).to_string();
                let key = format!("cart:{}", user);
                let mut c = st.rconn().await.map_err(|_| Fail::Internal)?;
                redis::cmd("HSET").arg(&key).arg(&field).arg(&val).query_async::<i64>(&mut c).await.map_err(rerr)?;
                redis::cmd("EXPIRE").arg(&key).arg(3600).query_async::<i64>(&mut c).await.map_err(rerr)?;
                return Ok(jr(200, json!({"ok": true})));
            } else if m == "GET" {
                let key = format!("cart:{}", user);
                let mut c = st.rconn().await.map_err(|_| Fail::Internal)?;
                let all: Vec<(String, String)> = redis::cmd("HGETALL").arg(&key).query_async(&mut c).await.map_err(rerr)?;
                let mut out = Map::new();
                for (k, v) in all {
                    let pv: Value = serde_json::from_str(&v).map_err(|_| Fail::Internal)?;
                    out.insert(k, pv);
                }
                return Ok(jr(200, Value::Object(out)));
            }
        }
        ["orders"] => {
            allowed = &["POST"];
            if m == "POST" {
                let b = parse_json_obj(&body)?;
                let uid = b.get("user_id").ok_or(Fail::Internal)?.clone();
                let items = b.get("items").ok_or(Fail::Internal)?.clone();
                let id = uuid::Uuid::new_v4().to_string();
                let order = json!({"id": id, "user_id": uid, "items": items}).to_string();
                let mut c = st.rconn().await.map_err(|_| Fail::Internal)?;
                redis::cmd("LPUSH").arg("orders").arg(&order).query_async::<i64>(&mut c).await.map_err(rerr)?;
                return Ok(jr(202, json!({"id": id, "status": "queued"})));
            }
        }
        ["orders", oid, "receipt"] => {
            allowed = &["GET"];
            if m == "GET" {
                let path = format!("{}/{}.txt", st.receipts.trim_end_matches('/').to_string().as_str().to_owned() + "", oid);
                let path = if st.receipts.ends_with('/') { format!("{}{}.txt", st.receipts, oid) } else { path };
                if !std::path::Path::new(&path).exists() {
                    return Ok(jr(404, json!({"detail": "receipt not ready"})));
                }
                let bytes = std::fs::read(&path).map_err(|_| Fail::Internal)?;
                let s = String::from_utf8(bytes).map_err(|_| Fail::Internal)?;
                let s = s.replace("\r\n", "\n").replace('\r', "\n");
                return Ok(resp(200, "text/plain; charset=utf-8", s));
            }
        }
        _ => {
            return Ok(jr(404, json!({"detail": "Not Found"})));
        }
    }
    let mut r = jr(405, json!({"detail": "Method Not Allowed"}));
    r.headers_mut().insert(header::ALLOW, HeaderValue::from_str(&allowed.join(", ")).unwrap());
    Ok(r)
}

fn is_route(segs: &[&str]) -> bool {
    matches!(
        segs,
        ["health"] | ["metrics"] | ["products"] | ["products", _] | ["cart", _] | ["orders"] | ["orders", _, "receipt"]
    )
}

async fn metrics(st: &Arc<State>) -> Value {
    let mut out = Map::new();
    {
        let lat = st.lat.lock().unwrap();
        let count = st.count.lock().unwrap();
        let errors = st.errors.lock().unwrap();
        for (route, samples) in lat.iter() {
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
                json!({"count": count.get(route).copied().unwrap_or(0), "errors": errors.get(route).copied().unwrap_or(0), "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let q: Result<Value, redis::RedisError> = async {
        let mut c = st.rconn().await?;
        let a: i64 = redis::cmd("LLEN").arg("orders").query_async(&mut c).await?;
        let b: i64 = redis::cmd("LLEN").arg("orders:processing").query_async(&mut c).await?;
        let f: i64 = redis::cmd("LLEN").arg("orders:failed").query_async(&mut c).await?;
        Ok(json!({"orders_pending": a, "orders_processing": b, "orders_failed": f}))
    }
    .await;
    out.insert(
        "queue".into(),
        match q {
            Ok(v) => v,
            Err(e) => json!({"error": e.to_string()}),
        },
    );
    Value::Object(out)
}

async fn handler(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let start = Instant::now();
    let (parts, body) = req.into_parts();
    let raw_path = parts.uri.path().to_string();
    let path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy().to_string();
    let query = parts.uri.query().unwrap_or("").to_string();
    let route = {
        let p = path.split('/').nth(1).unwrap_or("");
        if p.is_empty() { "root".to_string() } else { p.to_string() }
    };
    let body = to_bytes(body, usize::MAX).await.map(|b| b.to_vec()).unwrap_or_default();

    let segs: Vec<&str> = path.split('/').skip(1).collect();
    let nonempty = segs.iter().all(|s| !s.is_empty());
    let result: Result<Response<Body>, Fail> = if nonempty && is_route(&segs) {
        handle_route(&st, &parts.method, &segs, &query, body).await
    } else if path.len() > 1 && path.ends_with('/') && {
        let stripped = &path[..path.len() - 1];
        let s2: Vec<&str> = stripped.split('/').skip(1).collect();
        s2.iter().all(|s| !s.is_empty()) && is_route(&s2)
    } {
        let host = parts.headers.get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost");
        let mut loc = format!("http://{}{}", host, &raw_path[..raw_path.len() - 1]);
        if !query.is_empty() {
            loc.push('?');
            loc.push_str(&query);
        }
        let mut r = Response::new(Body::empty());
        *r.status_mut() = StatusCode::TEMPORARY_REDIRECT;
        r.headers_mut().insert(header::LOCATION, HeaderValue::from_str(&loc).unwrap_or(HeaderValue::from_static("/")));
        Ok(r)
    } else {
        Ok(jr(404, json!({"detail": "Not Found"})))
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    match result {
        Ok(r) => {
            let sc = r.status().as_u16();
            {
                let mut l = st.lat.lock().unwrap();
                let d = l.entry(route.clone()).or_default();
                if d.len() >= 500 {
                    d.pop_front();
                }
                d.push_back(ms);
            }
            *st.count.lock().unwrap().entry(route.clone()).or_default() += 1;
            if sc >= 500 {
                *st.errors.lock().unwrap().entry(route.clone()).or_default() += 1;
            }
            r
        }
        Err(Fail::PoolTimeout) => {
            eprintln!("PoolTimeout: couldn't get a connection");
            record_pool_like(&st, &route, ms);
            jr(503, json!({"error": "database busy"}))
        }
        Err(Fail::Cache) => {
            record_pool_like(&st, &route, ms);
            jr(500, json!({"error": "cache error"}))
        }
        Err(Fail::Internal) => {
            *st.errors.lock().unwrap().entry(route).or_default() += 1;
            jr(500, json!({"error": "internal error"}))
        }
    }
}

fn record_pool_like(st: &Arc<State>, route: &str, ms: f64) {
    {
        let mut l = st.lat.lock().unwrap();
        let d = l.entry(route.to_string()).or_default();
        if d.len() >= 500 {
            d.pop_front();
        }
        d.push_back(ms);
    }
    *st.count.lock().unwrap().entry(route.to_string()).or_default() += 1;
    *st.errors.lock().unwrap().entry(route.to_string()).or_default() += 1;
}

#[tokio::main]
async fn main() {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST", "db"));
    cfg.port(env("DB_PORT", "5432").parse().unwrap_or(5432));
    cfg.dbname(&env("DB_NAME", "shop"));
    cfg.user(&env("DB_USER", "shop"));
    cfg.password(env("DB_PASSWORD", ""));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let st = Arc::new(State {
        pg_cfg: cfg.clone(),
        sem: Arc::new(Semaphore::new(pool_max)),
        idle: Mutex::new(vec![]),
        pool_timeout,
        pool_max,
        redis: redis::Client::open(env("REDIS_URL", "redis://cache:6379/0")).expect("redis url"),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        lat: Default::default(),
        count: Default::default(),
        errors: Default::default(),
    });
    let _ = st.pool_max;
    // min_size=1: open one connection in the background
    {
        let st = st.clone();
        tokio::spawn(async move {
            if let Ok(c) = connect(&st.pg_cfg).await {
                st.idle.lock().unwrap().push(c);
            }
        });
    }
    let st2 = st.clone();
    let app: Router = Router::new().fallback(move |req: Request<Body>| {
        let st = st2.clone();
        async move { handler(st, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    eprintln!("api started");
    axum::serve(l, app).await.unwrap();
}
