use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

struct Pool {
    dsn: String,
    sem: Semaphore,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    timeout: Duration,
}

enum PgErr {
    Timeout,
    Other,
}

impl Pool {
    async fn connect(dsn: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
        let (client, conn) = tokio_postgres::connect(dsn, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(client)
    }

    async fn get(&self) -> Result<(tokio::sync::SemaphorePermit<'_>, tokio_postgres::Client), PgErr> {
        let deadline = Instant::now() + self.timeout;
        let permit = match tokio::time::timeout(self.timeout, self.sem.acquire()).await {
            Ok(Ok(p)) => p,
            _ => return Err(PgErr::Timeout),
        };
        if let Some(c) = self.idle.lock().unwrap().pop() {
            return Ok((permit, c));
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(PgErr::Timeout);
            }
            let left = deadline - now;
            let t = left.min(Duration::from_secs(2));
            if let Ok(Ok(c)) = tokio::time::timeout(t, Self::connect(&self.dsn)).await {
                return Ok((permit, c));
            }
            tokio::time::sleep(Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now()))).await;
        }
    }

    fn put(&self, c: tokio_postgres::Client) {
        self.idle.lock().unwrap().push(c);
    }
}

struct Metrics {
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    pool: Pool,
    redis: redis::Client,
    rconn: tokio::sync::Mutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    metrics: Mutex<Metrics>,
}

enum Out {
    Resp(Response),
    Exc,
}

fn jresp(status: u16, v: Value) -> Response {
    let mut r = Response::new(Body::from(serde_json::to_vec(&v).unwrap()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    r
}

fn detail(status: u16, msg: &str) -> Out {
    Out::Resp(jresp(status, json!({ "detail": msg })))
}

fn float_repr(f: f64) -> String {
    let s = format!("{:?}", f);
    if let Some(pos) = s.find('e') {
        let (m, e) = s.split_at(pos);
        let e = &e[1..];
        let (sign, digits) = if let Some(d) = e.strip_prefix('-') { ('-', d) } else { ('+', e) };
        format!("{}e{}{:0>2}", m, sign, digits)
    } else {
        s
    }
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else {
                float_repr(n.as_f64().unwrap())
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

fn route_methods(segs: &[&str]) -> Option<&'static str> {
    match segs {
        ["", "health"] | ["", "metrics"] | ["", "products"] => Some("GET"),
        ["", "products", _] => Some("GET"),
        ["", "cart", u] if !u.is_empty() => Some("POST"),
        ["", "orders"] => Some("POST"),
        ["", "orders", o, "receipt"] if !o.is_empty() => Some("GET"),
        _ => None,
    }
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    let (neg, d) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (ip, fp) = match d.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (d, None),
    };
    if ip.is_empty() || !ip.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(f) = fp {
        if !f.bytes().all(|b| b == b'0') {
            return None;
        }
    }
    let v: i128 = ip.parse().ok()?;
    Some(if neg { -v } else { v })
}

impl App {
    async fn redis_conn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = self.redis.get_multiplexed_async_connection().await?;
        *g = Some(c.clone());
        Ok(c)
    }

    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, redis::RedisError> {
        let mut c = self.redis_conn().await?;
        match cmd.query_async::<T>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => {
                if e.code().is_none() {
                    *self.rconn.lock().await = None;
                }
                Err(e)
            }
        }
    }
}

fn redis_out(e: redis::RedisError) -> Out {
    if e.code().is_some() && !e.is_io_error() {
        Out::Resp(jresp(500, json!({"error": "cache error"})))
    } else {
        Out::Exc
    }
}

async fn handle(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let method = req.method().clone();
    let raw_path = req.uri().path().to_string();
    let path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy().to_string();
    let route = {
        let r = path.split('/').nth(1).unwrap_or("");
        if r.is_empty() { "root".to_string() } else { r.to_string() }
    };
    let out = dispatch(&app, req, &method, &path).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut m = app.metrics.lock().unwrap();
    match out {
        Out::Exc => {
            *m.errors.entry(route).or_insert(0) += 1;
            jresp(500, json!({"error": "internal error"}))
        }
        Out::Resp(r) => {
            let d = m.lat.entry(route.clone()).or_default();
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if r.status().as_u16() >= 500 {
                *m.errors.entry(route).or_insert(0) += 1;
            }
            r
        }
    }
}

async fn dispatch(app: &Arc<App>, req: Request<Body>, method: &Method, path: &str) -> Out {
    let segs: Vec<&str> = path.split('/').collect();
    let allowed = match route_methods(&segs) {
        Some(a) => a,
        None => {
            if path.len() > 1 && path.ends_with('/') {
                let alt = &path[..path.len() - 1];
                let asegs: Vec<&str> = alt.split('/').collect();
                if route_methods(&asegs).is_some() {
                    let host = req
                        .headers()
                        .get(header::HOST)
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or("localhost")
                        .to_string();
                    let mut loc = format!("http://{}{}", host, req.uri().path().trim_end_matches('/'));
                    if let Some(q) = req.uri().query() {
                        loc.push('?');
                        loc.push_str(q);
                    }
                    let mut r = Response::new(Body::empty());
                    *r.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                    if let Ok(v) = HeaderValue::from_str(&loc) {
                        r.headers_mut().insert(header::LOCATION, v);
                    }
                    return Out::Resp(r);
                }
            }
            return detail(404, "Not Found");
        }
    };
    if method.as_str() != allowed {
        let mut r = jresp(405, json!({"detail": "Method Not Allowed"}));
        r.headers_mut().insert(header::ALLOW, HeaderValue::from_static(allowed));
        return Out::Resp(r);
    }
    match (allowed, &segs[..]) {
        (_, ["", "health"]) => Out::Resp(jresp(200, json!({"status": "ok"}))),
        (_, ["", "metrics"]) => metrics(app).await,
        (_, ["", "products"]) => {
            let mut cat = "cat-1".to_string();
            if let Some(q) = req.uri().query() {
                for (k, v) in form_urlencoded::parse(q.as_bytes()) {
                    if k == "category" {
                        cat = v.into_owned();
                    }
                }
            }
            products(app, &cat).await
        }
        (_, ["", "products", pid]) => match parse_pid(pid) {
            None => Out::Resp(jresp(
                422,
                json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                    "msg": "Input should be a valid integer, unable to parse string as an integer",
                    "input": pid}]}),
            )),
            Some(p) => product(app, p).await,
        },
        (_, ["", "cart", user]) => {
            let body = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
                Ok(b) => b,
                Err(_) => return Out::Exc,
            };
            add_to_cart(app, user, &body).await
        }
        (_, ["", "orders"]) => {
            let body = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
                Ok(b) => b,
                Err(_) => return Out::Exc,
            };
            create_order(app, &body).await
        }
        (_, ["", "orders", oid, "receipt"]) => receipt(app, oid).await,
        _ => detail(404, "Not Found"),
    }
}

async fn metrics(app: &Arc<App>) -> Out {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = ((s.len() as f64 * 0.95) as i64 - 1).rem_euclid(s.len() as i64) as usize;
                (json!(r1(s[s.len() / 2])), json!(r1(s[i95])))
            };
            out.insert(
                route.clone(),
                json!({
                    "count": m.count.get(route).copied().unwrap_or(0),
                    "errors": m.errors.get(route).copied().unwrap_or(0),
                    "p50_ms": p50,
                    "p95_ms": p95,
                }),
            );
        }
    }
    let mut q = Map::new();
    let mut err: Option<String> = None;
    for (name, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match app.rcmd::<i64>(redis::cmd("LLEN").arg(key)).await {
            Ok(n) => {
                q.insert(name.into(), json!(n));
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
    Out::Resp(jresp(200, Value::Object(out)))
}

fn pg_out(e: PgErr) -> Out {
    match e {
        PgErr::Timeout => Out::Resp(jresp(503, json!({"error": "database busy"}))),
        PgErr::Other => Out::Exc,
    }
}

async fn products(app: &Arc<App>, cat: &str) -> Out {
    let (_permit, c) = match app.pool.get().await {
        Ok(x) => x,
        Err(e) => return pg_out(e),
    };
    let res = c
        .query(
            "SELECT id::bigint, name::text, price::text FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await;
    match res {
        Ok(rows) => {
            app.pool.put(c);
            let v: Vec<Value> = rows
                .iter()
                .map(|r| {
                    let id: i64 = r.get(0);
                    let name: String = r.get(1);
                    let price: String = r.get(2);
                    json!({"id": id, "name": name, "price": price.parse::<f64>().unwrap_or(0.0)})
                })
                .collect();
            Out::Resp(jresp(200, Value::Array(v)))
        }
        Err(e) => {
            if e.as_db_error().is_some() {
                app.pool.put(c);
            }
            Out::Exc
        }
    }
}

async fn product(app: &Arc<App>, pid: i128) -> Out {
    let (_permit, c) = match app.pool.get().await {
        Ok(x) => x,
        Err(e) => return pg_out(e),
    };
    if let Err(e) = c.simple_query("SELECT pg_sleep(0.05)").await {
        if e.as_db_error().is_some() {
            app.pool.put(c);
        }
        return Out::Exc;
    }
    let pid_s = pid.to_string();
    let res = c
        .query_opt(
            "SELECT id::bigint, name::text, price::text, category::text FROM products WHERE id::numeric = $1::text::numeric",
            &[&pid_s],
        )
        .await;
    match res {
        Ok(row) => {
            app.pool.put(c);
            match row {
                None => detail(404, "Not Found"),
                Some(r) => {
                    let id: i64 = r.get(0);
                    let name: String = r.get(1);
                    let price: String = r.get(2);
                    let cat: Option<String> = r.get(3);
                    Out::Resp(jresp(
                        200,
                        json!({"id": id, "name": name, "price": price.parse::<f64>().unwrap_or(0.0), "category": cat}),
                    ))
                }
            }
        }
        Err(e) => {
            if e.as_db_error().is_some() {
                app.pool.put(c);
            }
            Out::Exc
        }
    }
}

async fn add_to_cart(app: &Arc<App>, user: &str, body: &[u8]) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Out::Exc,
    };
    let pid = match v.as_object().and_then(|o| o.get("product_id")) {
        Some(p) => py_str(p),
        None => return Out::Exc,
    };
    let key = format!("cart:{}", user);
    let dumped = serde_json::to_string(&v).unwrap();
    if let Err(e) = app.rcmd::<i64>(redis::cmd("HSET").arg(&key).arg(&pid).arg(&dumped)).await {
        return redis_out(e);
    }
    if let Err(e) = app.rcmd::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600)).await {
        return redis_out(e);
    }
    Out::Resp(jresp(200, json!({"ok": true})))
}

async fn get_cart(app: &Arc<App>, user: &str) -> Out {
    let key = format!("cart:{}", user);
    let items: Vec<(String, String)> = match app.rcmd(redis::cmd("HGETALL").arg(&key)).await {
        Ok(v) => v,
        Err(e) => return redis_out(e),
    };
    let mut m = Map::new();
    for (k, v) in items {
        match serde_json::from_str::<Value>(&v) {
            Ok(x) => {
                m.insert(k, x);
            }
            Err(_) => return Out::Exc,
        }
    }
    Out::Resp(jresp(200, Value::Object(m)))
}

async fn create_order(app: &Arc<App>, body: &[u8]) -> Out {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Out::Exc,
    };
    let o = match v.as_object() {
        Some(o) => o,
        None => return Out::Exc,
    };
    let (uid, items) = match (o.get("user_id"), o.get("items")) {
        (Some(u), Some(i)) => (u.clone(), i.clone()),
        _ => return Out::Exc,
    };
    let id = uuid::Uuid::new_v4().to_string();
    let order = json!({"id": id, "user_id": uid, "items": items});
    let s = serde_json::to_string(&order).unwrap();
    if let Err(e) = app.rcmd::<i64>(redis::cmd("LPUSH").arg("orders").arg(&s)).await {
        return redis_out(e);
    }
    let mut r = jresp(202, json!({"id": id, "status": "queued"}));
    *r.status_mut() = StatusCode::ACCEPTED;
    Out::Resp(r)
}

async fn receipt(app: &Arc<App>, oid: &str) -> Out {
    let path = format!("{}/{}.txt", app.receipts.trim_end_matches('/'), oid);
    let path = if app.receipts == "/" { format!("/{}.txt", oid) } else { path };
    if tokio::fs::metadata(&path).await.is_err() {
        return detail(404, "receipt not ready");
    }
    match tokio::fs::read(&path).await {
        Ok(b) => match String::from_utf8(b) {
            Ok(s) => {
                let s = s.replace("\r\n", "\n").replace('\r', "\n");
                let mut r = Response::new(Body::from(s));
                r.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                );
                Out::Resp(r)
            }
            Err(_) => Out::Exc,
        },
        Err(_) => Out::Exc,
    }
}

#[tokio::main]
async fn main() {
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let dsn = format!(
        "host={} port={} dbname={} user={} password={} connect_timeout=2",
        env("DB_HOST", ""),
        env("DB_PORT", "5432"),
        env("DB_NAME", ""),
        env("DB_USER", ""),
        env("DB_PASSWORD", "")
    );
    let pool_max: usize = env("DB_POOL_MAX", "10").parse().unwrap_or(10);
    let timeout: f64 = env("DB_POOL_TIMEOUT", "3").parse().unwrap_or(3.0);
    let app = Arc::new(App {
        pool: Pool {
            dsn,
            sem: Semaphore::new(pool_max),
            idle: Mutex::new(Vec::new()),
            timeout: Duration::from_secs_f64(timeout),
        },
        redis: redis::Client::open(env("REDIS_URL", "redis://cache:6379/0")).expect("redis url"),
        rconn: tokio::sync::Mutex::new(None),
        receipts: env("RECEIPTS_DIR", "/data/receipts"),
        metrics: Mutex::new(Metrics { lat: HashMap::new(), count: HashMap::new(), errors: HashMap::new() }),
    });
    // min_size=1: open one connection in the background at startup
    let a2 = app.clone();
    tokio::spawn(async move {
        loop {
            if let Ok(Ok(c)) = tokio::time::timeout(Duration::from_secs(2), Pool::connect(&a2.pool.dsn)).await {
                a2.pool.put(c);
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    let router = Router::new().fallback(handle_wrap).with_state(app);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, router).await.unwrap();
}

async fn handle_wrap(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    // GET /cart/{user} is dispatched here since route_methods reports POST first
    let segs: Vec<String> = percent_encoding::percent_decode_str(req.uri().path())
        .decode_utf8_lossy()
        .split('/')
        .map(|s| s.to_string())
        .collect();
    if req.method() == Method::GET && segs.len() == 3 && segs[1] == "cart" && !segs[2].is_empty() {
        let start = Instant::now();
        let out = get_cart(&app, &segs[2]).await;
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        let mut m = app.metrics.lock().unwrap();
        let route = "cart".to_string();
        return match out {
            Out::Exc => {
                *m.errors.entry(route).or_insert(0) += 1;
                jresp(500, json!({"error": "internal error"}))
            }
            Out::Resp(r) => {
                let d = m.lat.entry(route.clone()).or_default();
                if d.len() >= 500 {
                    d.pop_front();
                }
                d.push_back(ms);
                *m.count.entry(route.clone()).or_insert(0) += 1;
                if r.status().as_u16() >= 500 {
                    *m.errors.entry(route).or_insert(0) += 1;
                }
                r
            }
        };
    }
    handle(State(app), req).await
}
