use redis::{Client, Cmd, ConnectionAddr, FromRedisValue, RedisError, aio::MultiplexedConnection};
use tokio::sync::Mutex;

use crate::Failure;

pub struct Cache {
    client: Client,
    conn: Mutex<Option<(u64, MultiplexedConnection)>>,
    generation: std::sync::atomic::AtomicU64,
    pub writes: Mutex<()>,
}

impl Cache {
    pub fn new(url: &str) -> Result<Self, RedisError> {
        Ok(Self {
            client: Client::open(url)?,
            conn: Mutex::new(None),
            generation: 0.into(),
            writes: Mutex::new(()),
        })
    }

    pub async fn run<T: FromRedisValue>(&self, cmd: &Cmd) -> Result<T, CacheError> {
        let (id, mut conn) = {
            let mut slot = self.conn.lock().await;
            if let Some(conn) = &*slot {
                conn.clone()
            } else {
                let conn = self
                    .client
                    .get_multiplexed_async_connection()
                    .await
                    .map_err(|e| {
                        CacheError::new(e, Some(&self.client.get_connection_info().addr))
                    })?;
                let id = self
                    .generation
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                *slot = Some((id, conn.clone()));
                (id, conn)
            }
        };
        match cmd.query_async(&mut conn).await {
            Ok(val) => Ok(val),
            Err(err) => {
                if err.is_io_error() {
                    let mut slot = self.conn.lock().await;
                    if slot
                        .as_ref()
                        .is_some_and(|(generation, _)| *generation == id)
                    {
                        *slot = None;
                    }
                }
                Err(CacheError::new(err, None))
            }
        }
    }
}

pub struct CacheError {
    pub message: String,
    is_response: bool,
}

impl CacheError {
    fn new(err: RedisError, connecting: Option<&ConnectionAddr>) -> Self {
        let text = err.to_string();
        let code = err.code();
        let detail = err.detail().unwrap_or_default();
        let (message, is_response) = match code {
            Some("ERR") => (
                detail.to_string(),
                !matches!(
                    detail,
                    "max number of clients reached"
                        | "invalid password"
                        | "Client sent AUTH, but no password is set"
                ),
            ),
            Some("WRONGPASS" | "LOADING" | "NOAUTH") => (detail.to_string(), false),
            Some("EXECABORT" | "NOSCRIPT" | "READONLY" | "OOM" | "NOPERM") => {
                (detail.to_string(), true)
            }
            Some(code) if detail.is_empty() => (code.to_string(), true),
            Some(code) => (format!("{code} {detail}"), true),
            None if err.is_timeout() => (
                if connecting.is_some() {
                    "Timeout connecting to server"
                } else {
                    "Timeout reading from socket"
                }
                .into(),
                false,
            ),
            None if err.is_io_error() => {
                let message = match connecting {
                    Some(addr) => {
                        if let Some((description, rest)) = text.split_once(" (os error ") {
                            let number = rest.trim_end_matches(')');
                            format!("Error {number} connecting to {addr}. {description}.")
                        } else {
                            format!("Error {text} connecting to {addr}.")
                        }
                    }
                    None if err.is_connection_dropped() => "Connection closed by server.".into(),
                    None => text,
                };
                (message, false)
            }
            _ => (
                if detail.is_empty() {
                    text
                } else {
                    detail.to_string()
                },
                false,
            ),
        };
        Self {
            message,
            is_response,
        }
    }
}

impl From<CacheError> for Failure {
    fn from(err: CacheError) -> Self {
        if err.is_response {
            Failure::Cache(err.message)
        } else {
            Failure::internal(err.message)
        }
    }
}
