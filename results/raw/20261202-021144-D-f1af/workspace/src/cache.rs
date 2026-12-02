use redis::{Client, Cmd, ErrorKind, FromRedisValue, RedisError, aio::MultiplexedConnection};
use std::{env, fmt, time::Duration};
use tokio::sync::Mutex;

pub struct Cache {
    client: Client,
    connection: Mutex<Option<MultiplexedConnection>>,
    connect: redis::AsyncConnectionConfig,
}

pub struct CacheError<'a>(pub RedisError, pub &'a redis::ConnectionAddr);
impl CacheError<'_> {
    pub fn is_server_response(&self) -> bool {
        !matches!(
            self.0.kind(),
            ErrorKind::IoError
                | ErrorKind::AuthenticationFailed
                | ErrorKind::BusyLoadingError
                | ErrorKind::ParseError
                | ErrorKind::TypeError
                | ErrorKind::ClientError
                | ErrorKind::InvalidClientConfig
        ) && !matches!(
            self.0.code(),
            Some("NOAUTH" | "WRONGPASS" | "DENIED" | "LOADING")
        )
    }
}
impl fmt::Display for CacheError<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = self.0.detail().unwrap_or_default();
        if self.0.is_io_error() {
            let detail = self.0.to_string();
            if self.0.is_connection_refusal() {
                return write!(f, "Error 111 connecting to {}. Connection refused.", self.1);
            }
            if detail.contains("Name or service not known") {
                return write!(
                    f,
                    "Error -2 connecting to {}. Name or service not known.",
                    self.1
                );
            }
            if detail.contains("Temporary failure in name resolution") {
                return write!(
                    f,
                    "Error -3 connecting to {}. Temporary failure in name resolution.",
                    self.1
                );
            }
            if self.0.is_timeout() {
                return f.write_str("Timeout connecting to server");
            }
            return write!(f, "{detail}");
        }
        match self.0.code() {
            Some(
                "ERR" | "EXECABORT" | "LOADING" | "NOSCRIPT" | "READONLY" | "NOAUTH" | "NOPERM",
            ) => f.write_str(message),
            Some(code) => write!(f, "{code} {message}"),
            None if !message.is_empty() => f.write_str(message),
            _ => write!(f, "{}", self.0),
        }
    }
}
impl Cache {
    pub fn new() -> Result<Self, crate::db::Failure> {
        let uri = env::var("REDIS_URL")?;
        let mut connect = redis::AsyncConnectionConfig::new();
        for (key, value) in url::Url::parse(&uri)?.query_pairs() {
            if matches!(&*key, "socket_timeout" | "socket_connect_timeout") {
                let duration = Duration::try_from_secs_f64(value.parse()?)?;
                connect = if key == "socket_timeout" {
                    connect.set_response_timeout(duration)
                } else {
                    connect.set_connection_timeout(duration)
                };
            }
        }
        Ok(Self {
            client: Client::open(uri)?,
            connection: Mutex::new(None),
            connect,
        })
    }
    pub async fn command<T: FromRedisValue>(
        &self,
        cmd: &Cmd,
        read_only: bool,
    ) -> Result<T, CacheError<'_>> {
        self.command_locked(&mut *self.connection.lock().await, cmd, read_only)
            .await
    }
    async fn command_locked<T: FromRedisValue>(
        &self,
        slot: &mut Option<MultiplexedConnection>,
        cmd: &Cmd,
        read_only: bool,
    ) -> Result<T, CacheError<'_>> {
        let addr = &self.client.get_connection_info().addr;
        for attempt in 0..2 {
            if slot.is_none() {
                *slot = Some(
                    self.client
                        .get_multiplexed_async_connection_with_config(&self.connect)
                        .await
                        .map_err(|e| CacheError(e, addr))?,
                );
            }
            match cmd
                .query_async(slot.as_mut().expect("connected Redis socket"))
                .await
            {
                Ok(result) => return Ok(result),
                Err(e) => {
                    if e.is_io_error() {
                        *slot = None;
                    }
                    // A dropped connection can be recovered safely for reads;
                    // never replay an ambiguous queue insertion.
                    if !(read_only && attempt == 0 && e.is_connection_dropped()) {
                        return Err(CacheError(e, addr));
                    }
                }
            }
        }
        unreachable!("at most one Redis read retry")
    }
    pub async fn set_cart(
        &self,
        key: &str,
        field: &str,
        value: &str,
    ) -> Result<(), CacheError<'_>> {
        let mut conn = self.connection.lock().await;
        self.command_locked::<()>(
            &mut conn,
            redis::cmd("HSET").arg(key).arg(field).arg(value),
            false,
        )
        .await?;
        self.command_locked::<()>(&mut conn, redis::cmd("EXPIRE").arg(key).arg(3600), false)
            .await
    }
}
