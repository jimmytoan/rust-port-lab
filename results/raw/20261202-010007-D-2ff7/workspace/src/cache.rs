use crate::{ApiError, python_json};
use redis::{Client, Cmd, ErrorKind, RedisError, aio::MultiplexedConnection};
use serde_json::{Map, Value, json};
use std::{env, sync::Mutex};

pub struct Cache {
    client: Client,
    idle: Mutex<Vec<MultiplexedConnection>>,
    // The two async write endpoints run blocking redis-py operations on the
    // same event loop. A second write cannot split a cart's HSET and EXPIRE.
    writes: tokio::sync::Mutex<()>,
}
impl Cache {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            client: Client::open(env::var("REDIS_URL")?)?,
            idle: Mutex::default(),
            writes: tokio::sync::Mutex::new(()),
        })
    }
    async fn connection(&self) -> Result<MultiplexedConnection, RedisError> {
        let idle = self.idle.lock().unwrap().pop();
        if let Some(c) = idle {
            Ok(c)
        } else {
            self.client.get_multiplexed_async_connection().await
        }
    }
    async fn command<T: redis::FromRedisValue>(&self, cmd: Cmd) -> Result<T, RedisError> {
        // Do not replay a write after an ambiguous I/O failure.
        let mut c = self.connection().await?;
        let result = cmd.query_async(&mut c).await;
        if !matches!(&result, Err(e) if e.is_io_error()) {
            self.idle.lock().unwrap().push(c);
        }
        result
    }
    pub async fn add(&self, user: &str, body: &python_json::Value) -> Result<(), ApiError> {
        let key = format!("cart:{user}");
        let id = body.field("product_id")?.str_field()?;
        let payload = body.dumps();
        let _guard = self.writes.lock().await;
        self.command::<i64>(redis::cmd("HSET").arg(&key).arg(id).arg(payload).to_owned())
            .await
            .map_err(cache_error)?;
        self.command::<i64>(redis::cmd("EXPIRE").arg(&key).arg(3600).to_owned())
            .await
            .map_err(cache_error)?;
        Ok(())
    }
    pub async fn get(&self, user: &str) -> Result<String, ApiError> {
        let pairs: Vec<(String, String)> = self
            .command(redis::cmd("HGETALL").arg(format!("cart:{user}")).to_owned())
            .await
            .map_err(cache_error)?;
        let mut out = String::from("{");
        for (i, (k, v)) in pairs.into_iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            out.push_str(&serde_json::to_string(&k).map_err(ApiError::internal)?);
            out.push(':');
            python_json::parse_str(&v)?.append_response(&mut out)?;
        }
        out.push('}');
        Ok(out)
    }
    pub async fn order(&self, body: &python_json::Value) -> Result<String, ApiError> {
        let id = uuid::Uuid::new_v4().to_string();
        let user = body.field("user_id")?.dumps();
        let items = body.field("items")?.dumps();
        let order = format!(r#"{{"id": "{id}", "user_id": {user}, "items": {items}}}"#);
        let _guard = self.writes.lock().await;
        self.command::<i64>(redis::cmd("LPUSH").arg("orders").arg(order).to_owned())
            .await
            .map_err(cache_error)?;
        Ok(id)
    }
    pub async fn queue(&self) -> Value {
        let mut queue = Map::new();
        for (name, key) in [
            ("orders_pending", "orders"),
            ("orders_processing", "orders:processing"),
            ("orders_failed", "orders:failed"),
        ] {
            match self
                .command::<i64>(redis::cmd("LLEN").arg(key).to_owned())
                .await
            {
                Ok(n) => {
                    queue.insert(name.into(), json!(n));
                }
                Err(e) => {
                    let message = if e.is_io_error() {
                        self.connection_error(&e)
                    } else {
                        redis_message(&e)
                    };
                    return json!({"error": message});
                }
            }
        }
        Value::Object(queue)
    }
    fn connection_error(&self, e: &RedisError) -> String {
        let addr = &self.client.get_connection_info().addr;
        if e.is_connection_dropped() {
            return "Connection closed by server.".into();
        }
        if e.is_connection_refusal() {
            return format!("Error 111 connecting to {addr}. Connection refused.");
        }
        if e.to_string().contains("failed to lookup address") {
            return format!("Error -2 connecting to {addr}. Name or service not known.");
        }
        format!("Error connecting to {addr}. {e}.")
    }
}
// redis-py strips the prefix for its known server error classes only.
fn redis_message(e: &RedisError) -> String {
    match (e.code(), e.detail()) {
        (
            Some(
                "ERR" | "OOM" | "WRONGPASS" | "EXECABORT" | "LOADING" | "NOSCRIPT" | "READONLY"
                | "NOAUTH" | "NOPERM",
            ),
            detail,
        ) => detail.unwrap_or("").to_owned(),
        (Some(code), Some(detail)) if !detail.is_empty() => format!("{code} {detail}"),
        (Some(code), _) => code.to_owned(),
        _ => e.to_string(),
    }
}
fn cache_error(e: RedisError) -> ApiError {
    if matches!(
        e.kind(),
        ErrorKind::ResponseError
            | ErrorKind::ExtensionError
            | ErrorKind::ExecAbortError
            | ErrorKind::NoScriptError
            | ErrorKind::ReadOnly
            | ErrorKind::Moved
            | ErrorKind::Ask
            | ErrorKind::TryAgain
            | ErrorKind::ClusterDown
            | ErrorKind::CrossSlot
            | ErrorKind::MasterDown
            | ErrorKind::NotBusy
            | ErrorKind::NoSub
    ) && !matches!(e.code(), Some("NOAUTH" | "WRONGPASS"))
        && e.detail() != Some("max number of clients reached")
    {
        log_cache(&e);
        ApiError::Cache
    } else {
        ApiError::internal(e)
    }
}
fn log_cache(e: &RedisError) {
    crate::log(40, format_args!("redis error: {}", redis_message(e)));
}
