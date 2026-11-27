use axum::{body::Bytes, http::{header, HeaderMap, Method, StatusCode, Uri}, response::Response, Router};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

struct St {
    dsn: String,
    redis: redis::Client,
    sem: Semaphore,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    pool_timeout: f64,
    pool_max: usize,
    receipts: String,
    lat: Mutex<HashMap<String, VecDeque<f64>>>,
    lat_order: Mutex<Vec<String>>,
    count: Mutex<HashMap<String, u64>>,
    errors: Mutex<HashMap<String, u64>>,
}

enum Out {
    R(Response),
    Unhandled,
    PoolTimeout,
    CacheErr,
}

fn jresp(status: u16, v: Value) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(serde_json::to_string(&v).unwrap()))
        .unwrap()
}

fn detail(status: u16, msg: &str) -> Out {
    Out::R(jresp(status, json!({"detail": msg})))
}

// Python json.dumps formatting (ensure_ascii, ", " / ": ")
fn dumps(v: &Value, o: &mut String) {
    match v {
        Value::Null => o.push_str("null"),
        Value::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => o.push_str(&n.to_string()),
        Value::String(s) => dstr(s, o),
        Value::Array(a) => {
            o.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 { o.push_str(", "); }
                dumps(x, o);
            }
            o.push(']');
        }
        Value::Object(m) => {
            o.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 { o.push_str(", "); }
                dstr(k, o);
                o.push_str(": ");
                dumps(x, o);
            }
            o.push('}');
        }
    }
}
fn dstr(s: &str, o: &mut String) {
    o.push('"');
    for c in s.chars() {
        match c {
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
fn pystr(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Bool(b) => (if *b { "True" } else { "False" }).into(),
        Value::Null => "None".into(),
        other => { let mut s = String::new(); dumps(other, &mut s); s }
    }
}

fn redis_out(e: redis::RedisError) -> Out {
    if e.is_io_error() || e.is_connection_refusal() || e.is_connection_dropped() || e.is_timeout() || e.code().is_none() {
        Out::Unhandled
    } else {
        Out::CacheErr
    }
}

impl St {
    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, Out> {
        self.redis.get_multiplexed_async_connection().await.map_err(redis_out)
    }

    async fn db(&self) -> Result<(tokio::sync::SemaphorePermit<'_>, tokio_postgres::Client), Out> {
        let deadline = Instant::now() + Duration::from_secs_f64(self.pool_timeout);
        let fut = async {
            let permit = self.sem.acquire().await.unwrap();
            loop {
                let c = self.idle.lock().unwrap().pop();
                if let Some(c) = c { return (permit, c); }
                let r = tokio::time::timeout(Duration::from_secs(2), tokio_postgres::connect(&self.dsn, tokio_postgres::NoTls)).await;
                if let Ok(Ok((client, conn))) = r {
                    tokio::spawn(async move { let _ = conn.await; });
                    return (permit, client);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        match tokio::time::timeout_at(deadline.into(), fut).await {
            Ok(x) => Ok(x),
            Err(_) => Err(Out::PoolTimeout),
        }
    }
    fn give(&self, c: tokio_postgres::Client) {
        self.idle.lock().unwrap().push(c);
    }
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    let d = t.strip_prefix('+').or_else(|| t.strip_prefix('-')).unwrap_or(t);
    if d.is_empty() || !d.bytes().all(|b| b.is_ascii_digit()) { return None; }
    let neg = t.starts_with('-');
    match d.parse::<i128>() {
        Ok(n) => Some(if neg { -n } else { n }),
        Err(_) => Some(i128::MAX),
    }
}

async fn handle(st: &Arc<St>, method: &Method, path: &str, query: &str, headers: &HeaderMap, body: Bytes) -> Out {
    let segs: Vec<&str> = path.split('/').collect(); // leading ""
    let m = method.as_str();
    // (allowed method, route id)
    let route: Option<(&str, u8)> = match (segs.len(), segs.get(1).copied().unwrap_or("")) {
        (2, "health") => Some(("GET", 0)),
        (2, "metrics") => Some(("GET", 1)),
        (2, "products") => Some(("GET", 2)),
        (3, "products") if !segs[2].is_empty() => Some(("GET", 3)),
        (3, "cart") if !segs[2].is_empty() => Some(("POST", 4)),
        (2, "orders") => Some(("POST", 6)),
        (4, "orders") if !segs[2].is_empty() && segs[3] == "receipt" => Some(("GET", 7)),
        _ => None,
    };
    let Some((allowed, id)) = route else {
        if path.len() > 1 && path.ends_with('/') {
            let stripped = path.trim_end_matches('/');
            let ok = matches!(stripped, "/health" | "/metrics" | "/products" | "/orders")
                || (stripped.starts_with("/products/") && stripped.matches('/').count() == 2)
                || (stripped.starts_with("/cart/") && stripped.matches('/').count() == 2)
                || (stripped.starts_with("/orders/") && stripped.ends_with("/receipt") && stripped.matches('/').count() == 3 && stripped.len() > "/orders//receipt".len());
            if ok {
                let host = headers.get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost");
                let mut loc = format!("http://{}{}", host, percent_encoding::utf8_percent_encode(stripped, percent_encoding::NON_ALPHANUMERIC).to_string().replace("%2F", "/").replace("%2D", "-").replace("%2E", ".").replace("%5F", "_").replace("%7E", "~"));
                if !query.is_empty() { loc.push('?'); loc.push_str(query); }
                return Out::R(Response::builder().status(307).header(header::LOCATION, loc).body(axum::body::Body::empty()).unwrap());
            }
        }
        return detail(404, "Not Found");
    };
    // method check (cart has two routes)
    let id = if id == 4 && m == "GET" { 5 } else { id };
    if m != allowed && !(id == 5) {
        let mut r = jresp(405, json!({"detail": "Method Not Allowed"}));
        r.headers_mut().insert(header::ALLOW, allowed.parse().unwrap());
        return Out::R(r);
    }
    match id {
        0 => Out::R(jresp(200, json!({"status": "ok"}))),
        1 => metrics(st).await,
        2 => {
            let cat = form_urlencoded::parse(query.as_bytes()).filter(|(k, _)| k == "category").map(|(_, v)| v.into_owned()).last().unwrap_or_else(|| "cat-1".into());
            let (permit, c) = match st.db().await { Ok(x) => x, Err(e) => return e };
            let r = c.query("SELECT id::int8, name::text, price::float8 FROM products WHERE category = $1 ORDER BY price LIMIT 20", &[&cat]).await;
            match r {
                Ok(rows) => {
                    st.give(c);
                    drop(permit);
                    let v: Vec<Value> = rows.iter().map(|r| json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, Option<f64>>(2)})).collect();
                    Out::R(jresp(200, Value::Array(v)))
                }
                Err(_) => Out::Unhandled,
            }
        }
        3 => {
            let raw = segs[2];
            let Some(pid) = parse_pid(raw) else {
                return Out::R(jresp(422, json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"], "msg": "Input should be a valid integer, unable to parse string as an integer", "input": raw}]})));
            };
            let (permit, c) = match st.db().await { Ok(x) => x, Err(e) => return e };
            if c.simple_query("SELECT pg_sleep(0.05)").await.is_err() { return Out::Unhandled; }
            let pid: i64 = if pid > i64::MAX as i128 || pid < i64::MIN as i128 { i64::MIN } else { pid as i64 };
            let r = c.query_opt("SELECT id::int8, name::text, price::float8, category::text FROM products WHERE id = $1::int8", &[&pid]).await;
            match r {
                Ok(row) => {
                    st.give(c);
                    drop(permit);
                    match row {
                        None => detail(404, "Not Found"),
                        Some(r) => Out::R(jresp(200, json!({"id": r.get::<_, i64>(0), "name": r.get::<_, String>(1), "price": r.get::<_, Option<f64>>(2), "category": r.get::<_, Option<String>>(3)}))),
                    }
                }
                Err(_) => Out::Unhandled,
            }
        }
        4 => {
            let Ok(b) = serde_json::from_slice::<Value>(&body) else { return Out::Unhandled };
            let Some(pidv) = b.as_object().and_then(|o| o.get("product_id")) else { return Out::Unhandled };
            let field = pystr(pidv);
            let mut s = String::new();
            dumps(&b, &mut s);
            let key = format!("cart:{}", segs[2]);
            let mut c = match st.rconn().await { Ok(c) => c, Err(e) => return e };
            if let Err(e) = redis::cmd("HSET").arg(&key).arg(&field).arg(&s).query_async::<i64>(&mut c).await { return redis_out(e); }
            if let Err(e) = redis::cmd("EXPIRE").arg(&key).arg(3600).query_async::<i64>(&mut c).await { return redis_out(e); }
            Out::R(jresp(200, json!({"ok": true})))
        }
        5 => {
            let key = format!("cart:{}", segs[2]);
            let mut c = match st.rconn().await { Ok(c) => c, Err(e) => return e };
            let r: Result<Vec<(String, String)>, _> = redis::cmd("HGETALL").arg(&key).query_async(&mut c).await;
            match r {
                Err(e) => redis_out(e),
                Ok(items) => {
                    let mut m = Map::new();
                    for (k, v) in items {
                        match serde_json::from_str::<Value>(&v) { Ok(x) => { m.insert(k, x); } Err(_) => return Out::Unhandled }
                    }
                    Out::R(jresp(200, Value::Object(m)))
                }
            }
        }
        6 => {
            let Ok(b) = serde_json::from_slice::<Value>(&body) else { return Out::Unhandled };
            let Some(o) = b.as_object() else { return Out::Unhandled };
            let (Some(u), Some(items)) = (o.get("user_id"), o.get("items")) else { return Out::Unhandled };
            let oid = uuid::Uuid::new_v4().to_string();
            let mut order = Map::new();
            order.insert("id".into(), Value::String(oid.clone()));
            order.insert("user_id".into(), u.clone());
            order.insert("items".into(), items.clone());
            let mut s = String::new();
            dumps(&Value::Object(order), &mut s);
            let mut c = match st.rconn().await { Ok(c) => c, Err(e) => return e };
            if let Err(e) = redis::cmd("LPUSH").arg("orders").arg(&s).query_async::<i64>(&mut c).await { return redis_out(e); }
            Out::R(jresp(202, json!({"id": oid, "status": "queued"})))
        }
        _ => {
            let p = std::path::Path::new(&st.receipts).join(format!("{}.txt", segs[2]));
            if !p.exists() { return detail(404, "receipt not ready"); }
            match std::fs::read(&p).ok().and_then(|b| String::from_utf8(b).ok()) {
                None => Out::Unhandled,
                Some(t) => Out::R(Response::builder().status(200).header(header::CONTENT_TYPE, "text/plain; charset=utf-8").body(axum::body::Body::from(t)).unwrap()),
            }
        }
    }
}

async fn metrics(st: &Arc<St>) -> Out {
    let mut out = Map::new();
    {
        let lat = st.lat.lock().unwrap();
        let order = st.lat_order.lock().unwrap();
        let count = st.count.lock().unwrap();
        let errors = st.errors.lock().unwrap();
        for route in order.iter() {
            let samples = &lat[route];
            let mut s: Vec<f64> = samples.iter().cloned().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let n = s.len() as i64;
            let at = |i: i64| { let i = if i < 0 { i + n } else { i }; s[i as usize] };
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            out.insert(route.clone(), json!({
                "count": count.get(route).copied().unwrap_or(0),
                "errors": errors.get(route).copied().unwrap_or(0),
                "p50_ms": r1(at(n / 2)),
                "p95_ms": r1(at((n as f64 * 0.95) as i64 - 1)),
            }));
        }
    }
    let q = async {
        let mut c = st.rconn().await.map_err(|_| "connection error".to_string())?;
        let mut m = Map::new();
        for (k, l) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
            let n: i64 = redis::cmd("LLEN").arg(l).query_async(&mut c).await.map_err(|e| e.to_string())?;
            m.insert(k.into(), json!(n));
        }
        Ok::<_, String>(Value::Object(m))
    };
    match q.await {
        Ok(v) => { out.insert("queue".into(), v); }
        Err(e) => { out.insert("queue".into(), json!({"error": e})); }
    }
    Out::R(jresp(200, Value::Object(out)))
}

async fn entry(st: Arc<St>, req: axum::extract::Request) -> Response {
    let (parts, body) = req.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
    let uri: &Uri = &parts.uri;
    let path = percent_encoding::percent_decode_str(uri.path()).decode_utf8_lossy().into_owned();
    let query = uri.query().unwrap_or("");
    let route = path.split('/').nth(1).map(|s| if s.is_empty() { "root" } else { s }).unwrap_or("root").to_string();
    let start = Instant::now();
    let out = handle(&st, &parts.method, &path, query, &parts.headers, body).await;
    let resp = match out {
        Out::Unhandled => {
            *st.errors.lock().unwrap().entry(route).or_insert(0) += 1;
            return jresp(500, json!({"error": "internal error"}));
        }
        Out::PoolTimeout => jresp(503, json!({"error": "database busy"})),
        Out::CacheErr => jresp(500, json!({"error": "cache error"})),
        Out::R(r) => r,
    };
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    {
        let mut lat = st.lat.lock().unwrap();
        if !lat.contains_key(&route) { st.lat_order.lock().unwrap().push(route.clone()); }
        let d = lat.entry(route.clone()).or_default();
        if d.len() >= 500 { d.pop_front(); }
        d.push_back(ms);
    }
    *st.count.lock().unwrap().entry(route.clone()).or_insert(0) += 1;
    if resp.status().as_u16() >= 500 { *st.errors.lock().unwrap().entry(route).or_insert(0) += 1; }
    resp
}

#[tokio::main]
async fn main() {
    let e = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let dsn = format!("host={} port={} dbname={} user={} password={} connect_timeout=2",
        std::env::var("DB_HOST").unwrap(), e("DB_PORT", "5432"), std::env::var("DB_NAME").unwrap(), std::env::var("DB_USER").unwrap(), std::env::var("DB_PASSWORD").unwrap());
    let pool_max: usize = e("DB_POOL_MAX", "10").parse().unwrap();
    let st = Arc::new(St {
        dsn,
        redis: redis::Client::open(std::env::var("REDIS_URL").unwrap()).unwrap(),
        sem: Semaphore::new(pool_max),
        idle: Mutex::new(vec![]),
        pool_timeout: e("DB_POOL_TIMEOUT", "3").parse().unwrap(),
        pool_max,
        receipts: e("RECEIPTS_DIR", "/data/receipts"),
        lat: Default::default(), lat_order: Default::default(), count: Default::default(), errors: Default::default(),
    });
    let _ = st.pool_max;
    let app = Router::new().fallback(move |req: axum::extract::Request| entry(st.clone(), req));
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
