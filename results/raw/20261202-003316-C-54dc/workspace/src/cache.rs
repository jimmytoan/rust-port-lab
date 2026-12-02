use redis::{ConnectionAddr, ErrorKind, RedisError, aio::MultiplexedConnection};
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub struct Cache {
    client: redis::Client,
    connection: Mutex<Option<MultiplexedConnection>>,
}

impl Cache {
    pub fn new(url: &str) -> redis::RedisResult<Self> {
        Ok(Self {
            client: redis::Client::open(url)?,
            connection: Mutex::new(None),
        })
    }

    async fn command<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> redis::RedisResult<T> {
        let mut connection = {
            let mut cached = self.connection.lock().await;
            if cached.is_none() {
                *cached = Some(self.client.get_multiplexed_async_connection().await?);
            }
            cached
                .as_ref()
                .cloned()
                .ok_or_else(|| RedisError::from((ErrorKind::ClientError, "missing connection")))?
        };
        let result = cmd.query_async(&mut connection).await;
        if result.as_ref().is_err_and(|err| err.is_io_error()) {
            // Don't replay an in-flight command: the server may already have executed it.
            *self.connection.lock().await = None;
        }
        result
    }

    pub async fn put_cart(&self, key: &str, product: &str, value: &str) -> redis::RedisResult<()> {
        let _: i64 = self
            .command(redis::cmd("HSET").arg(key).arg(product).arg(value))
            .await?;
        let _: bool = self
            .command(redis::cmd("EXPIRE").arg(key).arg(3600))
            .await?;
        Ok(())
    }

    pub async fn enqueue(&self, value: &str) -> redis::RedisResult<()> {
        let _: i64 = self
            .command(redis::cmd("LPUSH").arg("orders").arg(value))
            .await?;
        Ok(())
    }

    pub async fn cart(&self, key: &str) -> redis::RedisResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.command(redis::cmd("HGETALL").arg(key)).await
    }

    async fn lengths(&self) -> redis::RedisResult<Value> {
        let pending: i64 = self.command(redis::cmd("LLEN").arg("orders")).await?;
        let processing: i64 = self
            .command(redis::cmd("LLEN").arg("orders:processing"))
            .await?;
        let failed: i64 = self
            .command(redis::cmd("LLEN").arg("orders:failed"))
            .await?;
        Ok(json!({"orders_pending":pending,"orders_processing":processing,"orders_failed":failed}))
    }

    pub async fn queue(&self) -> Value {
        match self.lengths().await {
            Ok(lengths) => lengths,
            Err(error) => {
                let addr = match &self.client.get_connection_info().addr {
                    ConnectionAddr::Tcp(h, p)
                    | ConnectionAddr::TcpTls {
                        host: h, port: p, ..
                    } => format!("{h}:{p}"),
                    ConnectionAddr::Unix(p) => p.display().to_string(),
                };
                let message = if error.is_connection_refusal() {
                    format!("Error 111 connecting to {addr}. Connection refused.")
                } else if error.is_connection_dropped() {
                    "Connection closed by server.".to_owned()
                } else {
                    server_message(&error)
                };
                json!({"error":message})
            }
        }
    }
}

pub fn is_response_error(error: &RedisError) -> bool {
    if matches!(
        error.kind(),
        ErrorKind::AuthenticationFailed | ErrorKind::BusyLoadingError
    ) {
        return false;
    }
    match error.code() {
        None | Some("WRONGPASS" | "NOAUTH" | "LOADING") => false,
        Some("ERR") => !matches!(
            error.detail(),
            Some("max number of clients reached" | "invalid password")
        ),
        _ => true,
    }
}

fn server_message(error: &RedisError) -> String {
    match (error.code(), error.detail()) {
        (
            Some(
                "ERR" | "OOM" | "WRONGPASS" | "EXECABORT" | "LOADING" | "NOSCRIPT" | "READONLY"
                | "NOAUTH" | "NOPERM",
            ),
            Some(detail),
        ) => detail.into(),
        (Some(code), Some(detail)) => format!("{code} {detail}"),
        _ => error.to_string(),
    }
}
