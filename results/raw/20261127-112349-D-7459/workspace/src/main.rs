use axum::{
    body::Body,
    http::{header, HeaderValue, Request, Response, StatusCode},
    Router,
};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AMutex, Semaphore};

// ---------- python-compatible formatting ----------
fn py_float(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let s = format!("{:e}", f.abs());
    let (mant, exp) = s.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let sign = if f < 0.0 { "-" } else { "" };
    if (-4..16).contains(&exp) {
        if exp >= 0 {
            let e = exp as usize;
            let mut d = digits.clone();
            while d.len() < e + 1 {
                d.push('0');
            }
            let (ip, fp) = d.split_at(e + 1);
            let fp = if fp.is_empty() { "0" } else { fp };
            format!("{sign}{ip}.{fp}")
        } else {
            format!("{sign}0.{}{}", "0".repeat((-exp - 1) as usize), digits)
        }
    } else {
        let m = if digits.len() > 1 { format!("{}.{}", &digits[..1], &digits[1..]) } else { digits };
        format!("{sign}{m}e{}{:02}", if exp < 0 { "-" } else { "+" }, exp.abs())
    }
}

fn num_str(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        i.to_string()
    } else if let Some(u) = n.as_u64() {
        u.to_string()
    } else {
        py_float(n.as_f64().unwrap_or(0.0))
    }
}

fn py_repr_str(s: &str) -> String {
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
            c if (c as u32) < 0x20 || c as u32 == 0x7f => o.push_str(&format!("\\x{:02x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push(q);
    o
}

fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True".into() } else { "False".into() },
        Value::Number(n) => num_str(n),
        Value::String(s) => py_repr_str(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, v)| format!("{}: {}", py_repr_str(k), py_repr(v))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        v => py_repr(v),
    }
}

fn dumps_str(s: &str, o: &mut String) {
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

fn py_dumps(v: &Value, o: &mut String) {
    match v {
        Value::Null => o.push_str("null"),
        Value::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => o.push_str(&num_str(n)),
        Value::String(s) => dumps_str(s, o),
        Value::Array(a) => {
            o.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    o.push_str(", ");
                }
                py_dumps(x, o);
            }
            o.push(']');
        }
        Value::Object(m) => {
            o.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    o.push_str(", ");
                }
                dumps_str(k, o);
                o.push_str(": ");
                py_dumps(x, o);
            }
            o.push('}');
        }
    }
}

struct Numeric(f64);

impl<'a> tokio_postgres::types::FromSql<'a> for Numeric {
    fn from_sql(_: &tokio_postgres::types::Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let rd = |i: usize| -> Result<i16, Box<dyn std::error::Error + Sync + Send>> {
            raw.get(i * 2..i * 2 + 2).map(|b| i16::from_be_bytes([b[0], b[1]])).ok_or_else(|| "short numeric".into())
        };
        let nd = rd(0)? as usize;
        let weight = rd(1)? as i32;
        let sign = rd(2)? as u16;
        if sign == 0xC000 {
            return Err("nan".into());
        }
        let mut s = String::new();
        if sign == 0x4000 {
            s.push('-');
        }
        s.push_str("0");
        let mut digs = Vec::new();
        for i in 0..nd {
            digs.push(rd(4 + i)?);
        }
        // integer part: groups with index 0..=weight
        let mut int_s = String::new();
        let mut frac_s = String::new();
        for g in 0..=weight.max(-1) {
            let d = digs.get(g as usize).copied().unwrap_or(0);
            int_s.push_str(&format!("{:04}", d));
        }
        // fractional groups start at weight+1
        let first_frac = weight + 1;
        if first_frac < 0 {
            for _ in 0..(-first_frac) {
                frac_s.push_str("0000");
            }
        }
        for g in (first_frac.max(0) as usize)..nd {
            frac_s.push_str(&format!("{:04}", digs[g]));
        }
        s.push_str(&int_s);
        s.push('.');
        s.push_str(&frac_s);
        s.push('0');
        Ok(Numeric(s.parse::<f64>()?))
    }
    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::NUMERIC
    }
}

// ---------- state ----------
struct Pg {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
}

#[derive(Default)]
struct Metrics {
    lat: Vec<(String, VecDeque<f64>)>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct State {
    pg: Pg,
    redis: redis::Client,
    rconn: AMutex<Option<redis::aio::MultiplexedConnection>>,
    receipts: String,
    pool_timeout: Duration,
    metrics: Mutex<Metrics>,
}

enum Out {
    Resp(u16, &'static str, Vec<u8>, Option<&'static str>),
    Exc,
}

fn jresp(status: u16, v: Value) -> Out {
    Out::Resp(status, "application/json", serde_json::to_vec(&v).unwrap(), None)
}

fn detail(status: u16, msg: &str) -> Out {
    jresp(status, json!({ "detail": msg }))
}

enum PgErr {
    Timeout,
    Other,
}

impl State {
    async fn pg_acquire(&self) -> Result<(tokio::sync::OwnedSemaphorePermit, tokio_postgres::Client), PgErr> {
        let fut = async {
            let permit = self.pg.sem.clone().acquire_owned().await.unwrap();
            loop {
                let c = self.pg.idle.lock().unwrap().pop();
                if let Some(c) = c {
                    return (permit, c);
                }
                let r = tokio::time::timeout(
                    Duration::from_secs(2),
                    self.pg.cfg.connect(tokio_postgres::NoTls),
                )
                .await;
                if let Ok(Ok((client, conn))) = r {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    return (permit, client);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(self.pool_timeout, fut).await.map_err(|_| PgErr::Timeout)
    }

    fn pg_release(&self, c: tokio_postgres::Client) {
        if !c.is_closed() {
            self.pg.idle.lock().unwrap().push(c);
        }
    }

    async fn rconn(&self) -> Result<redis::aio::MultiplexedConnection, redis::RedisError> {
        let mut g = self.rconn.lock().await;
        if let Some(c) = g.as_ref() {
            return Ok(c.clone());
        }
        let c = self.redis.get_multiplexed_async_connection().await?;
        *g = Some(c.clone());
        Ok(c)
    }

    async fn rcmd<T: redis::FromRedisValue>(&self, cmd: &mut redis::Cmd) -> Result<T, Out> {
        let mut c = self.rconn().await.map_err(|e| self.rerr(e))?;
        match cmd.query_async::<T>(&mut c).await {
            Ok(v) => Ok(v),
            Err(e) => Err(self.rerr_async(e).await),
        }
    }

    fn rerr(&self, e: redis::RedisError) -> Out {
        if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() || e.code().is_none() {
            Out::Exc
        } else {
            jresp(500, json!({"error": "cache error"}))
        }
    }

    async fn rerr_async(&self, e: redis::RedisError) -> Out {
        if e.is_io_error() || e.is_connection_dropped() || e.is_connection_refusal() {
            *self.rconn.lock().await = None;
        }
        self.rerr(e)
    }
}

// ---------- request helpers ----------
fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

fn query_param(q: &str, name: &str) -> Option<String> {
    let mut r = None;
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        if decode(&k.replace('+', " ")) == name {
            r = Some(decode(&v.replace('+', " ")));
        }
    }
    r
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    let (neg, rest) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let int_part = match rest.split_once('.') {
        Some((i, f)) => {
            if f.is_empty() || !f.bytes().all(|b| b == b'0') {
                return None;
            }
            i
        }
        None => rest,
    };
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let v: i128 = int_part.parse().unwrap_or(i128::MAX);
    Some(if neg { -v } else { v })
}

fn parse_body(b: &[u8]) -> Option<Value> {
    let s = std::str::from_utf8(b).ok()?;
    serde_json::from_str(s).ok()
}

// ---------- routes ----------
async fn route(st: &State, method: &str, path: &str, query: &str, body: Vec<u8>) -> Out {
    let segs: Vec<&str> = path.split('/').collect(); // leading "" first
    let seg = |i: usize| segs.get(i).copied();
    // (route id, allowed method)
    let matched: Option<(u8, &'static str)> = match (segs.len(), seg(1)) {
        (2, Some("health")) => Some((0, "GET")),
        (2, Some("metrics")) => Some((1, "GET")),
        (2, Some("products")) => Some((2, "GET")),
        (3, Some("products")) if !segs[2].is_empty() => Some((3, "GET")),
        (3, Some("cart")) if !segs[2].is_empty() => Some((4, "POST")),
        (2, Some("orders")) => Some((6, "POST")),
        (4, Some("orders")) if !segs[2].is_empty() && seg(3) == Some("receipt") => Some((7, "GET")),
        _ => None,
    };
    let Some((id, allowed)) = matched else {
        // redirect_slashes
        if path.len() > 1 && path.ends_with('/') {
            let p = &path[..path.len() - 1];
            let s2: Vec<&str> = p.split('/').collect();
            let ok = match (s2.len(), s2.get(1).copied()) {
                (2, Some("health" | "metrics" | "products" | "orders")) => true,
                (3, Some("products" | "cart")) => !s2[2].is_empty(),
                (4, Some("orders")) => !s2[2].is_empty() && s2[3] == "receipt",
                _ => false,
            };
            if ok {
                return Out::Resp(307, "", vec![], Some(""));
            }
        }
        return detail(404, "Not Found");
    };
    // /cart/{user}: GET and POST both allowed
    let ok_method = method == allowed || (id == 4 && method == "GET");
    if !ok_method {
        return Out::Resp(
            405,
            "application/json",
            serde_json::to_vec(&json!({"detail": "Method Not Allowed"})).unwrap(),
            Some(allowed),
        );
    }
    match (id, method) {
        (0, _) => jresp(200, json!({"status": "ok"})),
        (1, _) => metrics(st).await,
        (2, _) => {
            let cat = query_param(query, "category").unwrap_or_else(|| "cat-1".into());
            products(st, cat).await
        }
        (3, _) => product(st, segs[2]).await,
        (4, "GET") => get_cart(st, &decode(segs[2])).await,
        (4, _) => add_to_cart(st, &decode(segs[2]), body).await,
        (6, _) => create_order(st, body).await,
        (7, _) => receipt(st, &decode(segs[2])).await,
        _ => detail(404, "Not Found"),
    }
}

async fn metrics(st: &State) -> Out {
    let mut out = serde_json::Map::new();
    {
        let m = st.metrics.lock().unwrap();
        for (route, samples) in m.lat.iter() {
            let mut s: Vec<f64> = samples.iter().copied().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let n = s.len();
            let r1 = |x: f64| (x * 10.0).round() / 10.0;
            let (p50, p95) = if n == 0 {
                (Value::Null, Value::Null)
            } else {
                let i95 = ((n as f64 * 0.95) as i64) - 1;
                let i95 = if i95 < 0 { (n as i64 + i95) as usize } else { i95 as usize };
                (json!(r1(s[n / 2])), json!(r1(s[i95])))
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
    let mut q = serde_json::Map::new();
    let mut err: Option<String> = None;
    for (k, key) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        let r: Result<i64, Out> = st.rcmd(redis::cmd("LLEN").arg(key)).await;
        match r {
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
    jresp(200, Value::Object(out))
}

async fn products(st: &State, cat: String) -> Out {
    let (permit, c) = match st.pg_acquire().await {
        Ok(x) => x,
        Err(PgErr::Timeout) => return busy(st),
        Err(PgErr::Other) => return Out::Exc,
    };
    let r = c
        .query(
            "SELECT id, name, price FROM products WHERE category = $1 ORDER BY price LIMIT 20",
            &[&cat],
        )
        .await;
    st.pg_release(c);
    drop(permit);
    match r {
        Ok(rows) => {
            let mut v = Vec::new();
            for row in rows {
                let id: i64 = row.get(0);
                let name: String = row.get(1);
                let p: f64 = match row.try_get::<_, Numeric>(2) {
                    Ok(p) => p.0,
                    Err(_) => return Out::Exc,
                };
                v.push(json!({"id": id, "name": name, "price": p}));
            }
            jresp(200, Value::Array(v))
        }
        Err(_) => Out::Exc,
    }
}

fn busy(_st: &State) -> Out {
    jresp(503, json!({"error": "database busy"}))
}

async fn product(st: &State, raw: &str) -> Out {
    let pid_raw = decode(raw);
    let Some(pid) = parse_pid(&pid_raw) else {
        return jresp(
            422,
            json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
              "msg": "Input should be a valid integer, unable to parse string as an integer",
              "input": pid_raw}]}),
        );
    };
    // ids outside the i64 range can never match a row
    let pid: i64 = i64::try_from(pid).unwrap_or(0);
    let (permit, c) = match st.pg_acquire().await {
        Ok(x) => x,
        Err(PgErr::Timeout) => return busy(st),
        Err(PgErr::Other) => return Out::Exc,
    };
    let r = async {
        c.simple_query("SELECT pg_sleep(0.05)").await?;
        c.query_opt(
            "SELECT id, name, price, category FROM products WHERE id = $1",
            &[&pid],
        )
        .await
    }
    .await;
    st.pg_release(c);
    drop(permit);
    match r {
        Ok(Some(row)) => {
            let id: i64 = row.get(0);
            let name: String = row.get(1);
            let cat: String = row.get(3);
            let p: f64 = match row.try_get::<_, Numeric>(2) {
                Ok(p) => p.0,
                Err(_) => return Out::Exc,
            };
            jresp(200, json!({"id": id, "name": name, "price": p, "category": cat}))
        }
        Ok(None) => detail(404, "Not Found"),
        Err(_) => Out::Exc,
    }
}

async fn add_to_cart(st: &State, user: &str, body: Vec<u8>) -> Out {
    let Some(b) = parse_body(&body) else { return Out::Exc };
    let Some(pid) = b.as_object().and_then(|m| m.get("product_id")) else { return Out::Exc };
    let field = py_str(pid);
    let mut dumped = String::new();
    py_dumps(&b, &mut dumped);
    let key = format!("cart:{user}");
    let r: Result<i64, Out> = st.rcmd(redis::cmd("HSET").arg(&key).arg(&field).arg(&dumped)).await;
    if let Err(e) = r {
        return e;
    }
    let r: Result<i64, Out> = st.rcmd(redis::cmd("EXPIRE").arg(&key).arg(3600)).await;
    if let Err(e) = r {
        return e;
    }
    jresp(200, json!({"ok": true}))
}

async fn get_cart(st: &State, user: &str) -> Out {
    let r: Result<Vec<(String, String)>, Out> = st.rcmd(redis::cmd("HGETALL").arg(format!("cart:{user}"))).await;
    match r {
        Err(e) => e,
        Ok(items) => {
            let mut m = serde_json::Map::new();
            for (k, v) in items {
                match serde_json::from_str::<Value>(&v) {
                    Ok(x) => {
                        m.insert(k, x);
                    }
                    Err(_) => return Out::Exc,
                }
            }
            jresp(200, Value::Object(m))
        }
    }
}

async fn create_order(st: &State, body: Vec<u8>) -> Out {
    let Some(b) = parse_body(&body) else { return Out::Exc };
    let Some(m) = b.as_object() else { return Out::Exc };
    let (Some(u), Some(items)) = (m.get("user_id"), m.get("items")) else { return Out::Exc };
    let oid = uuid::Uuid::new_v4().to_string();
    let mut order = serde_json::Map::new();
    order.insert("id".into(), json!(oid));
    order.insert("user_id".into(), u.clone());
    order.insert("items".into(), items.clone());
    let mut s = String::new();
    py_dumps(&Value::Object(order), &mut s);
    let r: Result<i64, Out> = st.rcmd(redis::cmd("LPUSH").arg("orders").arg(&s)).await;
    if let Err(e) = r {
        return e;
    }
    jresp(202, json!({"id": oid, "status": "queued"}))
}

async fn receipt(st: &State, oid: &str) -> Out {
    let path = format!("{}/{}.txt", st.receipts, oid);
    if oid.contains('\0') || tokio::fs::metadata(&path).await.is_err() {
        return detail(404, "receipt not ready");
    }
    match tokio::fs::read(&path).await {
        Ok(b) => match String::from_utf8(b) {
            Ok(s) => {
                let s = s.replace("\r\n", "\n").replace('\r', "\n");
                Out::Resp(200, "text/plain; charset=utf-8", s.into_bytes(), None)
            }
            Err(_) => Out::Exc,
        },
        Err(_) => Out::Exc,
    }
}

// ---------- server ----------
async fn handle(st: Arc<State>, req: Request<Body>) -> Response<Body> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let body = axum::body::to_bytes(req.into_body(), usize::MAX).await.map(|b| b.to_vec()).unwrap_or_default();
    let path = decode(&raw_path);
    let rt = {
        let r = path.split('/').nth(1).unwrap_or("");
        if r.is_empty() { "root".to_string() } else { r.to_string() }
    };
    let start = Instant::now();
    let out = route(&st, &method, &path, &query, body).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let out = {
        let mut m = st.metrics.lock().unwrap();
        match &out {
            Out::Exc => {
                *m.errors.entry(rt.clone()).or_insert(0) += 1;
            }
            Out::Resp(status, ..) => {
                match m.lat.iter_mut().find(|(k, _)| *k == rt) {
                    Some((_, d)) => {
                        if d.len() == 500 {
                            d.pop_front();
                        }
                        d.push_back(ms);
                    }
                    None => m.lat.push((rt.clone(), VecDeque::from([ms]))),
                }
                *m.count.entry(rt.clone()).or_insert(0) += 1;
                if *status >= 500 {
                    *m.errors.entry(rt.clone()).or_insert(0) += 1;
                }
            }
        }
        out
    };
    let (status, ct, body, allow) = match out {
        Out::Resp(s, c, b, a) => (s, c, b, a),
        Out::Exc => (500, "application/json", serde_json::to_vec(&json!({"error": "internal error"})).unwrap(), None),
    };
    let mut b = Response::builder().status(StatusCode::from_u16(status).unwrap());
    if !ct.is_empty() {
        b = b.header(header::CONTENT_TYPE, ct);
    }
    if status == 405 {
        if let Some(a) = allow {
            b = b.header(header::ALLOW, a);
        }
    }
    if status == 307 {
        let loc = format!("http://{}{}{}", host, &raw_path[..raw_path.len() - 1], if query.is_empty() { String::new() } else { format!("?{query}") });
        if let Ok(v) = HeaderValue::from_str(&loc) {
            b = b.header(header::LOCATION, v);
        }
    }
    b.body(Body::from(body)).unwrap()
}

fn env(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("missing env {k}"))
}

fn healthcheck() -> ! {
    use std::io::{Read, Write};
    let ok = (|| -> Option<bool> {
        let mut s = std::net::TcpStream::connect_timeout(&"127.0.0.1:8000".parse().ok()?, Duration::from_secs(2)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
        s.write_all(b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n").ok()?;
        let mut buf = String::new();
        s.read_to_string(&mut buf).ok()?;
        Some(buf.starts_with("HTTP/1.0 200") || buf.starts_with("HTTP/1.1 200"))
    })();
    std::process::exit(if ok == Some(true) { 0 } else { 1 });
}

#[tokio::main]
async fn main() {
    let argv0 = std::env::args().next().unwrap_or_default();
    if argv0.rsplit('/').next().unwrap_or("").starts_with("python") {
        healthcheck();
    }
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST"));
    cfg.port(std::env::var("DB_PORT").unwrap_or_else(|_| "5432".into()).parse().unwrap_or(5432));
    cfg.dbname(&env("DB_NAME"));
    cfg.user(&env("DB_USER"));
    cfg.password(env("DB_PASSWORD"));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = std::env::var("DB_POOL_MAX").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
    let pool_timeout: f64 = std::env::var("DB_POOL_TIMEOUT").ok().and_then(|v| v.parse().ok()).unwrap_or(3.0);
    let st = Arc::new(State {
        pg: Pg { sem: Arc::new(Semaphore::new(pool_max)), idle: Mutex::new(vec![]), cfg },
        redis: redis::Client::open(env("REDIS_URL")).expect("bad REDIS_URL"),
        rconn: AMutex::new(None),
        receipts: std::env::var("RECEIPTS_DIR").unwrap_or_else(|_| "/data/receipts".into()),
        pool_timeout: Duration::from_secs_f64(pool_timeout),
        metrics: Mutex::new(Metrics::default()),
    });
    // min_size=1: open one connection in the background
    {
        let st = st.clone();
        tokio::spawn(async move {
            if let Ok((c, conn)) = st.pg.cfg.connect(tokio_postgres::NoTls).await {
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                st.pg.idle.lock().unwrap().push(c);
            }
        });
    }
    let app = Router::new().fallback(move |req: Request<Body>| {
        let st = st.clone();
        async move { handle(st, req).await }
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(l, app).await.unwrap();
}
