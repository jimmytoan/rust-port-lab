use crate::ApiError;
use redis::{
    Client, Cmd, ConnectionAddr, ErrorKind, FromRedisValue, RedisError, aio::MultiplexedConnection,
};
use std::sync::Mutex;

pub struct Cache {
    pub client: Client,
    idle: Mutex<Vec<Connection>>,
    // The original async write handlers execute synchronous Redis commands
    // without yielding between HSET and EXPIRE.
    pub writes: tokio::sync::Mutex<()>,
}

impl Cache {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            idle: Mutex::new(Vec::new()),
            writes: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn command<T: FromRedisValue>(&self, cmd: &Cmd) -> Result<T, Failure> {
        let cached = {
            let mut idle = self.idle.lock().unwrap();
            std::iter::from_fn(|| idle.pop()).find(|conn| !conn.driver.is_finished())
        };
        let mut conn = match cached {
            Some(conn) => conn,
            None => self.connect().await?,
        };
        // Never replay a write: a connection may fail after Redis applies it.
        let result = cmd.query_async(&mut conn.socket).await;
        if !result.as_ref().is_err_and(RedisError::is_io_error) {
            self.idle.lock().unwrap().push(conn);
        }
        result.map_err(|e| Failure {
            error: e,
            connecting: false,
        })
    }

    async fn connect(&self) -> Result<Connection, Failure> {
        let (socket, driver) = self
            .client
            .create_multiplexed_tokio_connection()
            .await
            .map_err(|error| Failure {
                error,
                connecting: true,
            })?;
        Ok(Connection {
            socket,
            driver: tokio::spawn(driver),
        })
    }

    pub fn message(&self, failure: &Failure) -> String {
        let e = &failure.error;
        if e.is_io_error() {
            if e.is_connection_refusal() && failure.connecting {
                let addr = match &self.client.get_connection_info().addr {
                    ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => {
                        format!("{host}:{port}")
                    }
                    ConnectionAddr::Unix(path) => path.display().to_string(),
                };
                return format!("Error 111 connecting to {addr}. Connection refused.");
            }
            if e.is_connection_dropped() {
                return "Connection closed by server.".into();
            }
        }
        if e.code() == Some("WRONGTYPE") {
            return "WRONGTYPE Operation against a key holding the wrong kind of value".into();
        }
        if e.kind() == ErrorKind::ResponseError
            && let Some(msg) = e.detail()
        {
            return msg.to_string();
        }
        e.to_string()
    }
}

struct Connection {
    socket: MultiplexedConnection,
    driver: tokio::task::JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub struct Failure {
    error: RedisError,
    connecting: bool,
}

impl From<Failure> for ApiError {
    fn from(failure: Failure) -> Self {
        use ErrorKind::*;
        let e = failure.error;
        match e.kind() {
            ResponseError | ExecAbortError | NoScriptError | Moved | Ask | TryAgain
            | ClusterDown | CrossSlot | MasterDown | ExtensionError | ReadOnly | NotBusy
            | NoSub => Self::Cache(e.to_string()),
            _ => Self::internal(e),
        }
    }
}
