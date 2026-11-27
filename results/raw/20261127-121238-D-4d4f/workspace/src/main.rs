use axum::body::Body;
use axum::http::{header, HeaderValue, Request, Response, StatusCode};
use axum::Router;
use percent_encoding::percent_decode_str;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

// ---------------------------------------------------------------- python-compatible json
fn py_float_repr(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let s = format!("{:e}", f.abs());
    let (m, e) = s.split_once('e').unwrap_or((&s, "0"));
    let exp: i32 = e.parse().unwrap_or(0);
    let digits: String = m.chars().filter(|c| *c != '.').collect();
    let mut out = String::new();
    if f < 0.0 {
        out.push('-');
    }
    if (-4..16).contains(&exp) {
        if exp >= 0 {
            let n = (exp + 1) as usize;
            if digits.len() <= n {
                out.push_str(&digits);
                out.push_str(&"0".repeat(n - digits.len()));
                out.push_str(".0");
            } else {
                out.push_str(&digits[..n]);
                out.push('.');
                out.push_str(&digits[n..]);
            }
        } else {
            out.push_str("0.");
            out.push_str(&"0".repeat((-exp - 1) as usize));
            out.push_str(&digits);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
    }
    out
}

fn py_number(n: &serde_json::Number) -> String {
    let s = n.to_string();
    if s.contains(['.', 'e', 'E']) {
        match s.parse::<f64>() {
            Ok(f) => py_float_repr(f),
            Err(_) => s,
        }
    } else if s == "-0" {
        "0".into()
    } else {
        s
    }
}

fn dump_str(s: &str, out: &mut String) {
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
            c if (c as u32) < 0x20 || (c as u32) > 0x7e && (c as u32) != 0x7f => {
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// json.dumps(value) with Python defaults.
fn py_dumps(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&py_number(n)),
        Value::String(s) => dump_str(s, out),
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
                dump_str(k, out);
                out.push_str(": ");
                py_dumps(x, out);
            }
            out.push('}');
        }
    }
}

fn py_str_repr(s: &str) -> String {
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
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => py_number(n),
        Value::String(s) => py_str_repr(s),
        Value::Array(a) => format!("[{}]", a.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter().map(|(k, x)| format!("{}: {}", py_str_repr(k), py_repr(x))).collect::<Vec<_>>().join(", ")
        ),
    }
}

fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        o => py_repr(o),
    }
}

// ---------------------------------------------------------------- redis (minimal RESP client)
#[derive(Debug)]
enum RErr {
    Response(String),
    Other(String),
}

#[derive(Debug)]
enum Resp {
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Resp>),
    Simple,
}

struct Conn {
    r: BufReader<TcpStream>,
}

struct Redis {
    host: String,
    port: u16,
    db: u32,
    idle: Mutex<Vec<Conn>>,
}

fn ioe(e: std::io::Error) -> RErr {
    RErr::Other(e.to_string())
}

impl Redis {
    fn from_url(url: &str) -> Redis {
        let rest = url.strip_prefix("redis://").unwrap_or(url);
        let rest = rest.rsplit_once('@').map(|x| x.1).unwrap_or(rest);
        let (hp, db) = match rest.split_once('/') {
            Some((h, d)) => (h, d.parse().unwrap_or(0)),
            None => (rest, 0),
        };
        let (host, port) = match hp.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse().unwrap_or(6379)),
            None => (hp.to_string(), 6379),
        };
        Redis { host: if host.is_empty() { "localhost".into() } else { host }, port, db, idle: Mutex::new(vec![]) }
    }

    async fn connect(&self) -> Result<Conn, RErr> {
        let s = TcpStream::connect((self.host.as_str(), self.port)).await.map_err(ioe)?;
        let _ = s.set_nodelay(true);
        let mut c = Conn { r: BufReader::new(s) };
        if self.db != 0 {
            let db = self.db.to_string();
            Self::roundtrip(&mut c, &[b"SELECT", db.as_bytes()]).await?;
        }
        Ok(c)
    }

    async fn read_resp(c: &mut Conn) -> Result<Resp, RErr> {
        let mut stack: Vec<(usize, Vec<Resp>)> = vec![];
        loop {
            let mut line = Vec::new();
            let n = c.r.read_until(b'\n', &mut line).await.map_err(ioe)?;
            if n == 0 {
                return Err(RErr::Other("connection closed".into()));
            }
            while matches!(line.last(), Some(b'\n') | Some(b'\r')) {
                line.pop();
            }
            if line.is_empty() {
                return Err(RErr::Other("bad reply".into()));
            }
            let body = String::from_utf8_lossy(&line[1..]).to_string();
            let mut val = match line[0] {
                b'+' => Resp::Simple,
                b'-' => return Err(RErr::Response(body)),
                b':' => Resp::Int(body.parse().map_err(|_| RErr::Other("bad int".into()))?),
                b'$' => {
                    let len: i64 = body.parse().map_err(|_| RErr::Other("bad len".into()))?;
                    if len < 0 {
                        Resp::Bulk(None)
                    } else {
                        let mut buf = vec![0u8; len as usize + 2];
                        c.r.read_exact(&mut buf).await.map_err(ioe)?;
                        buf.truncate(len as usize);
                        Resp::Bulk(Some(buf))
                    }
                }
                b'*' => {
                    let len: i64 = body.parse().map_err(|_| RErr::Other("bad len".into()))?;
                    if len > 0 {
                        stack.push((len as usize, Vec::with_capacity(len as usize)));
                        continue;
                    }
                    Resp::Array(vec![])
                }
                _ => return Err(RErr::Other("bad reply".into())),
            };
            loop {
                match stack.last_mut() {
                    None => return Ok(val),
                    Some((n, v)) => {
                        v.push(val);
                        if v.len() == *n {
                            let (_, v) = stack.pop().unwrap();
                            val = Resp::Array(v);
                        } else {
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn roundtrip(c: &mut Conn, args: &[&[u8]]) -> Result<Resp, RErr> {
        let mut buf = Vec::new();
        buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for a in args {
            buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            buf.extend_from_slice(a);
            buf.extend_from_slice(b"\r\n");
        }
        c.r.get_mut().write_all(&buf).await.map_err(ioe)?;
        Self::read_resp(c).await
    }

    async fn cmd(&self, args: &[&[u8]]) -> Result<Resp, RErr> {
        let pooled = self.idle.lock().unwrap().pop();
        if let Some(mut c) = pooled {
            match Self::roundtrip(&mut c, args).await {
                Ok(r) => {
                    self.idle.lock().unwrap().push(c);
                    return Ok(r);
                }
                Err(RErr::Response(m)) => {
                    self.idle.lock().unwrap().push(c);
                    return Err(RErr::Response(m));
                }
                Err(RErr::Other(_)) => {} // stale connection: retry once on a fresh one
            }
        }
        let mut c = self.connect().await?;
        match Self::roundtrip(&mut c, args).await {
            Ok(r) => {
                self.idle.lock().unwrap().push(c);
                Ok(r)
            }
            Err(RErr::Response(m)) => {
                self.idle.lock().unwrap().push(c);
                Err(RErr::Response(m))
            }
            Err(e) => Err(e),
        }
    }
}

// ---------------------------------------------------------------- postgres pool
struct Db {
    sem: Arc<Semaphore>,
    idle: Mutex<Vec<tokio_postgres::Client>>,
    cfg: tokio_postgres::Config,
    timeout: Duration,
}

struct PoolTimeout;

struct Lease {
    client: Option<tokio_postgres::Client>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Db {
    async fn get(&self) -> Result<Lease, PoolTimeout> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let permit = match tokio::time::timeout_at(deadline, self.sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => return Err(PoolTimeout),
        };
        loop {
            let cand = {
                let mut g = self.idle.lock().unwrap();
                g.pop()
            };
            if let Some(c) = cand {
                return Ok(Lease { client: Some(c), _permit: permit });
            }
            let fut = self.cfg.connect(tokio_postgres::NoTls);
            match tokio::time::timeout_at(deadline, fut).await {
                Ok(Ok((client, conn))) => {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    return Ok(Lease { client: Some(client), _permit: permit });
                }
                Ok(Err(_)) => {
                    let wake = tokio::time::Instant::now() + Duration::from_millis(150);
                    if wake >= deadline {
                        tokio::time::sleep_until(deadline).await;
                        return Err(PoolTimeout);
                    }
                    tokio::time::sleep_until(wake).await;
                }
                Err(_) => return Err(PoolTimeout),
            }
        }
    }

    fn put(&self, mut l: Lease) {
        if let Some(c) = l.client.take() {
            if !c.is_closed() {
                self.idle.lock().unwrap().push(c);
            }
        }
    }
}

// ---------------------------------------------------------------- app state
#[derive(Default)]
struct Metrics {
    order: Vec<String>,
    lat: HashMap<String, VecDeque<f64>>,
    count: HashMap<String, u64>,
    errors: HashMap<String, u64>,
}

struct App {
    db: Db,
    redis: Redis,
    receipts: String,
    metrics: Mutex<Metrics>,
}

struct Out {
    status: u16,
    ctype: Option<&'static str>,
    body: Vec<u8>,
    extra: Vec<(&'static str, String)>,
}

fn json_out(status: u16, v: Value) -> Out {
    Out { status, ctype: Some("application/json"), body: serde_json::to_vec(&v).unwrap_or_default(), extra: vec![] }
}

fn detail(status: u16, msg: &str, allow: Option<&str>) -> Out {
    let mut o = json_out(status, json!({ "detail": msg }));
    if let Some(a) = allow {
        o.extra.push(("allow", a.to_string()));
    }
    o
}

/// Unhandled exception => ServerErrorMiddleware (outside the metrics middleware).
struct Unhandled;

enum Fail {
    Unhandled,
    Out(Out),
}

fn redis_fail(e: RErr) -> Fail {
    match e {
        RErr::Response(_) => Fail::Out(json_out(500, json!({"error": "cache error"}))),
        RErr::Other(_) => Fail::Unhandled,
    }
}

fn pool_fail(_: PoolTimeout) -> Fail {
    Fail::Out(json_out(503, json!({"error": "database busy"})))
}

fn parse_pid(s: &str) -> Option<i128> {
    let t = s.trim();
    if let Ok(i) = t.parse::<i128>() {
        return Some(i);
    }
    let digits_ok = t.chars().all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E'));
    if digits_ok && (t.contains('.') || t.contains('e') || t.contains('E')) {
        if let Ok(f) = t.parse::<f64>() {
            if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e30 {
                return Some(f as i128);
            }
        }
    }
    None
}

fn query_param(q: &str, name: &str) -> Option<String> {
    let mut res = None;
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().to_string();
        if dec(k) == name {
            res = Some(dec(v));
        }
    }
    res
}

#[derive(Clone, Copy, PartialEq)]
enum Rt {
    Health,
    Metrics,
    Products,
    Product,
    CartPost,
    CartGet,
    OrderPost,
    Receipt,
}

/// returns (matching routes for the path in definition order, captured params)
fn match_path(path: &str) -> (Vec<(Rt, &'static str)>, Vec<String>) {
    let p: Vec<&str> = path.split('/').collect();
    let ne = |s: &&str| !s.is_empty();
    match p.as_slice() {
        ["", "health"] => (vec![(Rt::Health, "GET")], vec![]),
        ["", "metrics"] => (vec![(Rt::Metrics, "GET")], vec![]),
        ["", "products"] => (vec![(Rt::Products, "GET")], vec![]),
        ["", "products", id] if ne(id) => (vec![(Rt::Product, "GET")], vec![id.to_string()]),
        ["", "cart", u] if ne(u) => (vec![(Rt::CartPost, "POST"), (Rt::CartGet, "GET")], vec![u.to_string()]),
        ["", "orders"] => (vec![(Rt::OrderPost, "POST")], vec![]),
        ["", "orders", o, "receipt"] if ne(o) => (vec![(Rt::Receipt, "GET")], vec![o.to_string()]),
        _ => (vec![], vec![]),
    }
}

fn full_match(path: &str, method: &str) -> bool {
    match_path(path).0.iter().any(|(_, m)| *m == method)
}

async fn dispatch(app: &App, method: &str, path: &str, query: &str, host: &str, body: Body) -> Result<Out, Fail> {
    let (routes, params) = match_path(path);
    if routes.is_empty() {
        let alt = if let Some(s) = path.strip_suffix('/') { s.to_string() } else { format!("{path}/") };
        if path != "/" && !alt.is_empty() && full_match(&alt, method) {
            let enc = alt.split('/').map(|s| percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()).collect::<Vec<_>>().join("/");
            let mut loc = format!("http://{host}{enc}");
            if !query.is_empty() {
                loc.push('?');
                loc.push_str(query);
            }
            return Ok(Out { status: 307, ctype: None, body: vec![], extra: vec![("location", loc)] });
        }
        return Ok(detail(404, "Not Found", None));
    }
    let rt = match routes.iter().find(|(_, m)| *m == method) {
        Some((r, _)) => *r,
        None => return Ok(detail(405, "Method Not Allowed", Some(routes[0].1))),
    };
    match rt {
        Rt::Health => Ok(json_out(200, json!({"status": "ok"}))),
        Rt::Metrics => Ok(metrics(app).await),
        Rt::Products => {
            let category = query_param(query, "category").unwrap_or_else(|| "cat-1".into());
            let lease = app.db.get().await.map_err(pool_fail)?;
            let r = lease
                .client
                .as_ref()
                .unwrap()
                .query("SELECT id, name, price::float8 AS p FROM products WHERE category = $1 ORDER BY price LIMIT 20", &[&category])
                .await;
            let rows = match r {
                Ok(r) => {
                    app.db.put(lease);
                    r
                }
                Err(_) => return Err(Fail::Unhandled),
            };
            let mut arr = Vec::with_capacity(rows.len());
            for r in rows {
                let id: i64 = r.try_get(0).map_err(|_| Fail::Unhandled)?;
                let name: String = r.try_get(1).map_err(|_| Fail::Unhandled)?;
                let price: f64 = r.try_get(2).map_err(|_| Fail::Unhandled)?;
                arr.push(json!({"id": id, "name": name, "price": price}));
            }
            Ok(json_out(200, Value::Array(arr)))
        }
        Rt::Product => {
            let raw = &params[0];
            let pid = match parse_pid(raw) {
                Some(p) => p,
                None => {
                    return Ok(json_out(
                        422,
                        json!({"detail": [{"type": "int_parsing", "loc": ["path", "pid"],
                            "msg": "Input should be a valid integer, unable to parse string as an integer",
                            "input": raw}]}),
                    ))
                }
            };
            let lease = app.db.get().await.map_err(pool_fail)?;
            let c = lease.client.as_ref().unwrap();
            if c.simple_query("SELECT pg_sleep(0.05)").await.is_err() {
                return Err(Fail::Unhandled);
            }
            let row = if let Ok(p) = i64::try_from(pid) {
                match c.query_opt("SELECT id, name, price::float8 AS p, category FROM products WHERE id = $1::bigint", &[&p]).await {
                    Ok(r) => r,
                    Err(_) => return Err(Fail::Unhandled),
                }
            } else {
                None
            };
            app.db.put(lease);
            match row {
                None => Ok(detail(404, "Not Found", None)),
                Some(r) => {
                    let id: i64 = r.try_get(0).map_err(|_| Fail::Unhandled)?;
                    let name: String = r.try_get(1).map_err(|_| Fail::Unhandled)?;
                    let price: f64 = r.try_get(2).map_err(|_| Fail::Unhandled)?;
                    let cat: String = r.try_get(3).map_err(|_| Fail::Unhandled)?;
                    Ok(json_out(200, json!({"id": id, "name": name, "price": price, "category": cat})))
                }
            }
        }
        Rt::CartPost => {
            let bytes = axum::body::to_bytes(body, usize::MAX).await.map_err(|_| Fail::Unhandled)?;
            let v: Value = serde_json::from_slice(&bytes).map_err(|_| Fail::Unhandled)?;
            let pidv = v.as_object().and_then(|o| o.get("product_id")).ok_or(Fail::Unhandled)?;
            let field = py_str(pidv);
            let mut dumped = String::new();
            py_dumps(&v, &mut dumped);
            let key = format!("cart:{}", params[0]);
            app.redis.cmd(&[b"HSET", key.as_bytes(), field.as_bytes(), dumped.as_bytes()]).await.map_err(redis_fail)?;
            app.redis.cmd(&[b"EXPIRE", key.as_bytes(), b"3600"]).await.map_err(redis_fail)?;
            Ok(json_out(200, json!({"ok": true})))
        }
        Rt::CartGet => {
            let key = format!("cart:{}", params[0]);
            let r = app.redis.cmd(&[b"HGETALL", key.as_bytes()]).await.map_err(redis_fail)?;
            let mut m = Map::new();
            if let Resp::Array(items) = r {
                let mut it = items.into_iter();
                while let (Some(Resp::Bulk(Some(k))), Some(Resp::Bulk(Some(v)))) = (it.next(), it.next()) {
                    let k = String::from_utf8(k).map_err(|_| Fail::Unhandled)?;
                    let v: Value = serde_json::from_slice(&v).map_err(|_| Fail::Unhandled)?;
                    m.insert(k, v);
                }
            }
            Ok(json_out(200, Value::Object(m)))
        }
        Rt::OrderPost => {
            let bytes = axum::body::to_bytes(body, usize::MAX).await.map_err(|_| Fail::Unhandled)?;
            let v: Value = serde_json::from_slice(&bytes).map_err(|_| Fail::Unhandled)?;
            let o = v.as_object().ok_or(Fail::Unhandled)?;
            let user = o.get("user_id").ok_or(Fail::Unhandled)?;
            let items = o.get("items").ok_or(Fail::Unhandled)?;
            let id = uuid::Uuid::new_v4().to_string();
            let mut order = Map::new();
            order.insert("id".into(), Value::String(id.clone()));
            order.insert("user_id".into(), user.clone());
            order.insert("items".into(), items.clone());
            let mut dumped = String::new();
            py_dumps(&Value::Object(order), &mut dumped);
            app.redis.cmd(&[b"LPUSH", b"orders", dumped.as_bytes()]).await.map_err(redis_fail)?;
            Ok(json_out(202, json!({"id": id, "status": "queued"})))
        }
        Rt::Receipt => {
            let sep = if app.receipts.ends_with('/') { "" } else { "/" };
            let path = format!("{}{}{}.txt", app.receipts, sep, params[0]);
            if tokio::fs::metadata(&path).await.is_err() {
                return Ok(detail(404, "receipt not ready", None));
            }
            let data = tokio::fs::read(&path).await.map_err(|_| Fail::Unhandled)?;
            let s = String::from_utf8(data).map_err(|_| Fail::Unhandled)?;
            let s = s.replace("\r\n", "\n").replace('\r', "\n");
            Ok(Out { status: 200, ctype: Some("text/plain; charset=utf-8"), body: s.into_bytes(), extra: vec![] })
        }
    }
}

fn r1(x: f64) -> f64 {
    let y = (x * 10.0).round() / 10.0;
    y
}

async fn metrics(app: &App) -> Out {
    let mut out = Map::new();
    {
        let m = app.metrics.lock().unwrap();
        for route in &m.order {
            let mut s: Vec<f64> = m.lat[route].iter().copied().collect();
            s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let (p50, p95) = if s.is_empty() {
                (Value::Null, Value::Null)
            } else {
                let i95 = (s.len() as f64 * 0.95) as i64 - 1;
                let idx = if i95 < 0 { (s.len() as i64 + i95) as usize } else { i95 as usize };
                (json!(r1(s[s.len() / 2])), json!(r1(s[idx.min(s.len() - 1)])))
            };
            out.insert(
                route.clone(),
                json!({"count": m.count.get(route).copied().unwrap_or(0), "errors": m.errors.get(route).copied().unwrap_or(0), "p50_ms": p50, "p95_ms": p95}),
            );
        }
    }
    let mut q = Map::new();
    let mut err: Option<String> = None;
    for (name, k) in [("orders_pending", "orders"), ("orders_processing", "orders:processing"), ("orders_failed", "orders:failed")] {
        match app.redis.cmd(&[b"LLEN", k.as_bytes()]).await {
            Ok(Resp::Int(n)) => {
                q.insert(name.into(), json!(n));
            }
            Ok(_) => {
                err = Some("unexpected".into());
                break;
            }
            Err(RErr::Response(e)) | Err(RErr::Other(e)) => {
                err = Some(e);
                break;
            }
        }
    }
    if let Some(e) = err {
        out.insert("queue".into(), json!({"error": e}));
    } else {
        out.insert("queue".into(), Value::Object(q));
    }
    json_out(200, Value::Object(out))
}

async fn handler(app: Arc<App>, req: Request<Body>) -> Response<Body> {
    let method = req.method().as_str().to_string();
    let raw_path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let host = req.headers().get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("localhost").to_string();
    let path = percent_decode_str(&raw_path).decode_utf8_lossy().to_string();
    let route = path.split('/').nth(1).filter(|s| !s.is_empty()).unwrap_or("root").to_string();
    let start = Instant::now();
    let res = dispatch(&app, &method, &path, &query, &host, req.into_body()).await;
    let out = match res {
        Ok(o) => Some(o),
        Err(Fail::Out(o)) => Some(o),
        Err(Fail::Unhandled) => None,
    };
    let out = match out {
        Some(o) => {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let mut m = app.metrics.lock().unwrap();
            if !m.lat.contains_key(&route) {
                m.order.push(route.clone());
            }
            let d = m.lat.entry(route.clone()).or_insert_with(VecDeque::new);
            if d.len() >= 500 {
                d.pop_front();
            }
            d.push_back(ms);
            *m.count.entry(route.clone()).or_insert(0) += 1;
            if o.status >= 500 {
                *m.errors.entry(route.clone()).or_insert(0) += 1;
            }
            o
        }
        None => {
            let mut m = app.metrics.lock().unwrap();
            *m.errors.entry(route.clone()).or_insert(0) += 1;
            json_out(500, json!({"error": "internal error"}))
        }
    };
    let mut b = Response::builder().status(StatusCode::from_u16(out.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR));
    if let Some(ct) = out.ctype {
        b = b.header(header::CONTENT_TYPE, ct);
    }
    for (k, v) in out.extra {
        if let Ok(hv) = HeaderValue::from_str(&v) {
            b = b.header(k, hv);
        }
    }
    b.body(Body::from(out.body)).unwrap_or_else(|_| Response::new(Body::empty()))
}

// ---------------------------------------------------------------- healthcheck shim (invoked as `python -c ...urlopen(url)`)
fn health_shim() -> i32 {
    use std::io::{Read, Write};
    use std::net::ToSocketAddrs;
    let args: Vec<String> = std::env::args().collect();
    let joined = args.join(" ");
    let url = joined.find("http://").map(|i| {
        let rest = &joined[i + 7..];
        let end = rest.find(['\'', '"', ' ']).unwrap_or(rest.len());
        rest[..end].to_string()
    });
    let url = url.unwrap_or_else(|| "localhost:8000/health".into());
    let (hostport, path) = match url.find('/') {
        Some(i) => (url[..i].to_string(), url[i..].to_string()),
        None => (url.clone(), "/".to_string()),
    };
    let hp = if hostport.contains(':') { hostport.clone() } else { format!("{hostport}:80") };
    let addrs = match hp.to_socket_addrs() {
        Ok(a) => a,
        Err(_) => return 1,
    };
    for a in addrs {
        if let Ok(mut s) = std::net::TcpStream::connect_timeout(&a, Duration::from_secs(2)) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let req = format!("GET {path} HTTP/1.1\r\nHost: {hostport}\r\nConnection: close\r\n\r\n");
            if s.write_all(req.as_bytes()).is_err() {
                continue;
            }
            let mut buf = String::new();
            let mut tmp = [0u8; 512];
            if let Ok(n) = s.read(&mut tmp) {
                buf.push_str(&String::from_utf8_lossy(&tmp[..n]));
            }
            let code = buf.split_whitespace().nth(1).and_then(|c| c.parse::<u16>().ok()).unwrap_or(0);
            return if (200..300).contains(&code) { 0 } else { 1 };
        }
    }
    1
}

fn env(name: &str, default: Option<&str>) -> String {
    match std::env::var(name) {
        Ok(v) => v,
        Err(_) => match default {
            Some(d) => d.to_string(),
            None => {
                eprintln!("missing env {name}");
                std::process::exit(1)
            }
        },
    }
}

#[tokio::main]
async fn main() {
    let argv0 = std::env::args().next().unwrap_or_default();
    if argv0.rsplit('/').next() == Some("python") {
        std::process::exit(health_shim());
    }
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env("DB_HOST", None));
    cfg.port(env("DB_PORT", Some("5432")).parse().unwrap_or(5432));
    cfg.dbname(&env("DB_NAME", None));
    cfg.user(&env("DB_USER", None));
    cfg.password(env("DB_PASSWORD", None));
    cfg.connect_timeout(Duration::from_secs(2));
    let pool_max: usize = env("DB_POOL_MAX", Some("10")).parse().unwrap_or(10);
    let pool_timeout: f64 = env("DB_POOL_TIMEOUT", Some("3")).parse().unwrap_or(3.0);
    let app = Arc::new(App {
        db: Db {
            sem: Arc::new(Semaphore::new(pool_max)),
            idle: Mutex::new(vec![]),
            cfg,
            timeout: Duration::from_secs_f64(pool_timeout),
        },
        redis: Redis::from_url(&env("REDIS_URL", None)),
        receipts: env("RECEIPTS_DIR", Some("/data/receipts")),
        metrics: Mutex::new(Metrics::default()),
    });
    // pool min_size=1: keep one connection warm, retrying in the background like psycopg_pool
    let a3 = app.clone();
    tokio::spawn(async move {
        loop {
            match a3.db.cfg.connect(tokio_postgres::NoTls).await {
                Ok((client, conn)) => {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    a3.db.idle.lock().unwrap().push(client);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
            }
        }
    });
    let a2 = app.clone();
    let router = Router::new().fallback(move |req: Request<Body>| {
        let a = a2.clone();
        async move { handler(a, req).await }
    });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.expect("bind");
    eprintln!("api started pool_max={pool_max}");
    axum::serve(listener, router).await.expect("serve");
}
