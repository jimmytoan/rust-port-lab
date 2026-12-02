use crate::{internal, pyjson, Failure, Result};
use redis::{
    Client, Cmd, Connection, ConnectionAddr, ConnectionLike, FromRedisValue, Parser, RedisError,
    RedisResult,
};
use std::sync::Mutex;
use std::{
    error::Error,
    io::{self, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

pub struct Cache {
    client: Client,
    idle: Mutex<Vec<CacheConnection>>,
    socket_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
}

impl Cache {
    pub fn new(url: &str) -> redis::RedisResult<Self> {
        // redis-py accepts the documented unix:// scheme.
        let url = if let Some(tail) = url.strip_prefix("unix://") {
            format!("redis+unix://{tail}")
        } else {
            url.to_owned()
        };
        let parsed = url::Url::parse(&url).ok();
        let timeout = |key| {
            parsed
                .as_ref()?
                .query_pairs()
                .find(|(k, _)| k == key)?
                .1
                .parse::<f64>()
                .ok()
                .and_then(|s| Duration::try_from_secs_f64(s).ok())
        };
        let socket_timeout = timeout("socket_timeout");
        let connect_timeout = timeout("socket_connect_timeout").or(socket_timeout);
        Ok(Self {
            client: Client::open(url)?,
            socket_timeout,
            connect_timeout,
            idle: Mutex::new(Vec::new()),
        })
    }

    fn connect(&self) -> Result<CacheConnection> {
        let info = self.client.get_connection_info();
        if let ConnectionAddr::Tcp(host, port) = &info.addr {
            let address = (host.as_str(), *port);
            let socket = if let Some(timeout) = self.connect_timeout {
                address.to_socket_addrs().and_then(|addrs| {
                    let mut error =
                        io::Error::new(io::ErrorKind::AddrNotAvailable, "No usable Redis address");
                    for addr in addrs {
                        match TcpStream::connect_timeout(&addr, timeout) {
                            Ok(socket) => return Ok(socket),
                            Err(e) => error = e,
                        }
                    }
                    Err(error)
                })
            } else {
                TcpStream::connect(address)
            }
            .map_err(|e| connect_error(&info.addr, e.into()))?;
            socket.set_nodelay(true).map_err(internal)?;
            socket
                .set_read_timeout(self.socket_timeout)
                .map_err(internal)?;
            socket
                .set_write_timeout(self.socket_timeout)
                .map_err(internal)?;
            let mut conn = CacheConnection::Tcp(socket, Parser::new());
            let username = info.redis.username.as_deref().filter(|u| !u.is_empty());
            let password = info.redis.password.as_deref().unwrap_or("");
            if username.is_some() || !password.is_empty() {
                let mut auth = redis::cmd("AUTH");
                if let Some(u) = username {
                    auth.arg(u);
                }
                let mut reply = conn.command(auth.arg(password));
                if username.is_some()
                    && reply.as_ref().is_err_and(|e| {
                        e.detail().is_some_and(|s| {
                            s.eq_ignore_ascii_case("wrong number of arguments for 'auth' command")
                        })
                    })
                {
                    reply = conn.command(redis::cmd("AUTH").arg(password));
                }
                if reply.map_err(classify)? != redis::Value::Okay {
                    return Err(internal("Invalid Username or Password"));
                }
            }
            for (field, value) in [("LIB-NAME", "redis-py"), ("LIB-VER", "5.2.1")] {
                if let Err(e) = conn
                    .command(redis::cmd("CLIENT").arg("SETINFO").arg(field).arg(value))
                    .map_err(classify)
                {
                    if !matches!(e, Failure::Cache(_)) {
                        return Err(e);
                    }
                }
            }
            if info.redis.db != 0
                && conn
                    .command(redis::cmd("SELECT").arg(info.redis.db))
                    .map_err(classify)?
                    != redis::Value::Okay
            {
                return Err(internal("Invalid Database"));
            }
            Ok(conn)
        } else {
            let conn = match self.connect_timeout {
                Some(timeout) => self.client.get_connection_with_timeout(timeout),
                None => self.client.get_connection(),
            }
            .map_err(|e| connect_error(&info.addr, e))?;
            conn.set_read_timeout(self.socket_timeout)
                .map_err(internal)?;
            conn.set_write_timeout(self.socket_timeout)
                .map_err(internal)?;
            Ok(CacheConnection::Library(conn))
        }
    }

    fn run<T: FromRedisValue>(&self, cmd: &Cmd) -> Result<T> {
        let cached = self.idle.lock().unwrap().pop();
        let mut conn = match cached {
            Some(c) if c.ready() => c,
            _ => self.connect()?,
        };
        let out = conn.command(cmd);
        if !out
            .as_ref()
            .is_err_and(|e| e.is_io_error() || e.code().is_none())
        {
            self.idle.lock().unwrap().push(conn);
        }
        let value = out.map_err(|e| {
            if e.is_timeout() {
                internal("Timeout reading from socket")
            } else if e.is_connection_dropped() {
                internal("Connection closed by server.")
            } else {
                classify(e)
            }
        })?;
        redis::from_owned_redis_value(value).map_err(classify)
    }

    pub fn get_cart(&self, user: &str) -> Result<String> {
        let fields: Vec<(String, String)> =
            self.run(redis::cmd("HGETALL").arg(format!("cart:{user}")))?;
        let mut out = indexmap::IndexMap::new();
        for (key, value) in fields {
            out.insert(
                key.encode_utf16().collect(),
                pyjson::parse_text(&value).map_err(internal)?,
            );
        }
        pyjson::Value::Object(out).dump(false).map_err(internal)
    }

    pub fn add_to_cart(&self, user: &str, body: pyjson::Value) -> Result<()> {
        let key = format!("cart:{user}");
        let field = body
            .get("product_id")
            .ok_or_else(|| internal("missing product_id"))
            .and_then(|v| v.str_value().map_err(internal))?;
        let payload = body.dump(true).map_err(internal)?;
        self.run::<i64>(redis::cmd("HSET").arg(&key).arg(field).arg(payload))?;
        self.run::<i64>(redis::cmd("EXPIRE").arg(key).arg(3600))?;
        Ok(())
    }

    pub fn enqueue(&self, mut body: pyjson::Value) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let order = pyjson::Value::Object(
            [
                ("id".encode_utf16().collect(), pyjson::Value::string(&id)),
                (
                    "user_id".encode_utf16().collect(),
                    body.take("user_id")
                        .ok_or_else(|| internal("missing user_id"))?,
                ),
                (
                    "items".encode_utf16().collect(),
                    body.take("items")
                        .ok_or_else(|| internal("missing items"))?,
                ),
            ]
            .into_iter()
            .collect(),
        );
        let payload = order.dump(true).map_err(internal)?;
        self.run::<i64>(redis::cmd("LPUSH").arg("orders").arg(payload))?;
        Ok(id)
    }

    pub fn queue(&self) -> serde_json::Value {
        let len = |key| self.run::<i64>(redis::cmd("LLEN").arg(key));
        let result = (|| -> Result<_> {
            Ok(
                serde_json::json!({"orders_pending": len("orders")?, "orders_processing": len("orders:processing")?, "orders_failed": len("orders:failed")?}),
            )
        })();
        result.unwrap_or_else(|e| serde_json::json!({"error": e.message()}))
    }
}

// Keep Redis's RESP codec and command construction; own the plain TCP stream
// so a dead idle socket can be detected *before* sending a non-idempotent write.
enum CacheConnection {
    Tcp(TcpStream, Parser),
    Library(Connection),
}
impl CacheConnection {
    fn ready(&self) -> bool {
        match self {
            Self::Tcp(socket, _) => {
                if socket.set_nonblocking(true).is_err() {
                    return false;
                }
                let peek = socket.peek(&mut [0u8]);
                socket.set_nonblocking(false).is_ok()
                    && peek.is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
            }
            Self::Library(conn) => conn.is_open(),
        }
    }
    fn command(&mut self, cmd: &Cmd) -> RedisResult<redis::Value> {
        match self {
            Self::Tcp(socket, parser) => {
                socket.write_all(&cmd.get_packed_command())?;
                parser.parse_value(socket)?.extract_error()
            }
            Self::Library(conn) => conn.req_command(cmd)?.extract_error(),
        }
    }
}

fn classify(e: RedisError) -> Failure {
    let Some(code) = e.code() else {
        return internal(e);
    };
    let detail = e.detail().unwrap_or("");
    match code {
        "LOADING" | "NOAUTH" | "WRONGPASS" => internal(detail),
        "ERR" if detail == "max number of clients reached" || detail == "invalid password" => {
            internal(detail)
        }
        "ERR" | "OOM" | "EXECABORT" | "NOSCRIPT" | "READONLY" | "NOPERM" => {
            Failure::Cache(detail.into())
        }
        _ => Failure::Cache(if detail.is_empty() {
            code.to_owned()
        } else {
            format!("{code} {detail}")
        }),
    }
}

fn connect_error(addr: &ConnectionAddr, err: RedisError) -> Failure {
    if err.is_timeout() {
        return internal("Timeout connecting to server");
    }
    if let Some(e) = err.source().and_then(|e| e.downcast_ref::<io::Error>()) {
        let host = match addr {
            ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => {
                format!("{host}:{port}")
            }
            ConnectionAddr::Unix(path) => path.display().to_string(),
        };
        let detail = e.to_string();
        let description = detail
            .split_once(" (os error ")
            .map_or(detail.as_str(), |(msg, _)| msg);
        if let Some(code) = e.raw_os_error() {
            return internal(format!("Error {code} connecting to {host}. {description}."));
        }
        return internal(format!("Error {description} connecting to {host}."));
    }
    classify(err)
}
