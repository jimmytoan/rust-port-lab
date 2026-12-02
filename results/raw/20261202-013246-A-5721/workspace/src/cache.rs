use std::{error::Error, io};

use redis::{Client, Cmd, ConnectionAddr, ErrorKind, RedisError, aio::MultiplexedConnection};
use tokio::sync::Mutex;

use crate::ApiError;

pub struct Cache {
    client: Client,
    connection: Mutex<(u64, Option<MultiplexedConnection>)>,
}

impl Cache {
    pub fn new(url: &str) -> Result<Self, RedisError> {
        Ok(Self {
            client: Client::open(url)?,
            connection: Mutex::default(),
        })
    }

    async fn run<T: redis::FromRedisValue>(&self, cmd: &Cmd) -> Result<T, RedisError> {
        let (generation, mut conn) = {
            let mut slot = self.connection.lock().await;
            if slot.1.is_none() {
                slot.1 = Some(self.client.get_multiplexed_async_connection().await?);
                slot.0 = slot.0.wrapping_add(1);
            }
            (slot.0, slot.1.as_ref().unwrap().clone())
        };
        let result = cmd.query_async(&mut conn).await;
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == ErrorKind::IoError)
        {
            let mut slot = self.connection.lock().await;
            if slot.0 == generation {
                slot.1 = None;
            }
        }
        // Do not replay writes if the connection dropped while the command was in flight.
        result
    }

    pub async fn command<T: redis::FromRedisValue>(&self, cmd: &Cmd) -> Result<T, ApiError> {
        self.run(cmd).await.map_err(|err| {
            let message = self.message(&err);
            if is_response_error(&err) {
                ApiError::Cache(message)
            } else {
                ApiError::Internal(message)
            }
        })
    }

    pub async fn llen(&self, key: &str) -> Result<i64, String> {
        self.run(redis::cmd("LLEN").arg(key))
            .await
            .map_err(|e| self.message(&e))
    }

    fn message(&self, err: &RedisError) -> String {
        if let (Some(code), Some(detail)) = (err.code(), err.detail()) {
            return match code {
                "ERR" | "OOM" | "WRONGPASS" | "EXECABORT" | "LOADING" | "NOSCRIPT" | "READONLY"
                | "NOAUTH" | "NOPERM" => detail.to_owned(),
                _ => format!("{code} {detail}"),
            };
        }
        if let Some(io) = err.source().and_then(|e| e.downcast_ref::<io::Error>()) {
            if err.is_connection_dropped() {
                return "Connection closed by server.".into();
            }
            let addr = match &self.client.get_connection_info().addr {
                ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => {
                    format!("{host}:{port}")
                }
                ConnectionAddr::Unix(path) => path.display().to_string(),
            };
            let msg = io.to_string();
            if let Some(errno) = io.raw_os_error() {
                let msg = msg.split(" (os error ").next().unwrap_or(&msg);
                return format!("Error {errno} connecting to {addr}. {msg}.");
            }
            if msg.contains("Name or service not known") {
                return format!("Error -2 connecting to {addr}. Name or service not known.");
            }
        }
        err.detail()
            .map(str::to_owned)
            .unwrap_or_else(|| err.to_string())
    }
}

fn is_response_error(err: &RedisError) -> bool {
    match err.code() {
        Some("LOADING" | "WRONGPASS" | "NOAUTH") | None => false,
        Some("ERR") => !matches!(
            err.detail(),
            Some(
                "max number of clients reached"
                    | "invalid password"
                    | "wrong number of arguments for 'auth' command"
                    | "wrong number of arguments for 'AUTH' command"
            )
        ),
        Some(_) => true,
    }
}
