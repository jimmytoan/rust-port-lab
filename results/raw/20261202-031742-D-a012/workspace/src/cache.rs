use redis::{Cmd, FromRedisValue, RedisError, aio::MultiplexedConnection};
use tokio::sync::Mutex;

pub struct Cache {
    client: redis::Client,
    connection: Mutex<Option<std::sync::Arc<MultiplexedConnection>>>,
    // Python's async write endpoints don't yield between Redis commands.
    pub writes: Mutex<()>,
}

impl Cache {
    pub fn new(url: &str) -> redis::RedisResult<Self> {
        Ok(Self {
            client: redis::Client::open(url)?,
            connection: Mutex::new(None),
            writes: Mutex::new(()),
        })
    }

    pub async fn run<T: FromRedisValue>(&self, cmd: &Cmd) -> redis::RedisResult<T> {
        let conn = {
            let mut shared = self.connection.lock().await;
            if shared.is_none() {
                *shared = Some(self.client.get_multiplexed_async_connection().await?.into());
            }
            // The connection is a cheap handle to a single multiplexed socket.
            shared.as_ref().expect("connection was set").clone()
        };
        let result = cmd.query_async(&mut conn.as_ref().clone()).await;
        if let Err(ref error) = result {
            if error.is_io_error() {
                let mut shared = self.connection.lock().await;
                if shared
                    .as_ref()
                    .is_some_and(|current| std::sync::Arc::ptr_eq(current, &conn))
                {
                    *shared = None;
                }
            }
        }
        result
    }
}

pub fn response_error(error: &RedisError) -> bool {
    !matches!(
        error.code(),
        Some("NOAUTH" | "WRONGPASS" | "LOADING" | "MAXCONNECTIONS")
    ) && !matches!(
        (error.code(), error.detail()),
        (
            Some("ERR"),
            Some("max number of clients reached" | "invalid password")
        )
    ) && error.code().is_some()
}

pub fn message(error: &RedisError) -> String {
    match (error.code(), error.detail()) {
        (
            Some(
                "ERR" | "LOADING" | "WRONGPASS" | "NOAUTH" | "OOM" | "NOSCRIPT" | "NOPERM"
                | "READONLY" | "EXECABORT",
            ),
            Some(detail),
        ) => detail.to_owned(),
        (Some(code), Some(detail)) => format!("{code} {detail}"),
        _ => error.to_string(),
    }
}
