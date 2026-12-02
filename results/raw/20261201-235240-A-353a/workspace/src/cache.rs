use std::sync::Mutex;

use redis::{ErrorKind, RedisError, aio::MultiplexedConnection};
use serde_json::{Value, json};

use crate::{ApiError, pyjson};

pub struct Cache {
    client: redis::Client,
    idle: Mutex<Vec<MultiplexedConnection>>,
}

impl Cache {
    pub fn new(url: String) -> Self {
        Self {
            client: redis::Client::open(url).expect("REDIS_URL"),
            idle: Mutex::new(Vec::new()),
        }
    }

    async fn run<T: redis::FromRedisValue>(
        &self,
        command: &redis::Cmd,
        read_only: bool,
    ) -> Result<T, RedisError> {
        let idle = self.idle.lock().unwrap().pop();
        let mut conn = match idle {
            Some(conn) => conn,
            None => self.client.get_multiplexed_async_connection().await?,
        };
        let mut result = command.query_async(&mut conn).await;
        if result.as_ref().is_err_and(|e| e.is_connection_dropped()) {
            // A pooled connection may have closed while idle. redis-py checks for this
            // before sending the next command. Do not retry ambiguous writes.
            if read_only {
                conn = self.client.get_multiplexed_async_connection().await?;
                result = command.query_async(&mut conn).await;
            }
        }
        if !result.as_ref().is_err_and(RedisError::is_io_error) {
            self.idle.lock().unwrap().push(conn);
        }
        result
    }

    pub async fn add(&self, user: &str, body: pyjson::Value) -> Result<(), ApiError> {
        let id = body
            .get("product_id")
            .ok_or_else(|| ApiError::internal("missing product_id"))?;
        let hash = format!("cart:{user}");
        let field = pyjson::str(id).map_err(ApiError::internal)?;
        let value = pyjson::dumps(&body);
        let _: i64 = self
            .run(redis::cmd("HSET").arg(&hash).arg(field).arg(value), false)
            .await
            .map_err(api_error)?;
        let _: bool = self
            .run(redis::cmd("EXPIRE").arg(hash).arg(3600), false)
            .await
            .map_err(api_error)?;
        Ok(())
    }

    pub async fn cart(&self, user: &str) -> Result<String, ApiError> {
        // Use pairs rather than a HashMap to keep the order returned by Redis.
        let items: Vec<(String, String)> = self
            .run(redis::cmd("HGETALL").arg(format!("cart:{user}")), true)
            .await
            .map_err(api_error)?;
        let mut result = Vec::with_capacity(items.len());
        for (key, value) in items {
            result.push((key, pyjson::loads_str(&value).map_err(ApiError::internal)?));
        }
        pyjson::response(&pyjson::Value::object(result)).map_err(ApiError::internal)
    }

    pub async fn enqueue(&self, body: pyjson::Value) -> Result<Value, ApiError> {
        let order_id = uuid::Uuid::new_v4().to_string();
        let user = body
            .get("user_id")
            .ok_or_else(|| ApiError::internal("missing user_id"))?;
        let items = body
            .get("items")
            .ok_or_else(|| ApiError::internal("missing items"))?;
        let order = pyjson::Value::object([
            ("id", order_id.as_str().into()),
            ("user_id", user.clone()),
            ("items", items.clone()),
        ]);
        let _: i64 = self
            .run(
                redis::cmd("LPUSH").arg("orders").arg(pyjson::dumps(&order)),
                false,
            )
            .await
            .map_err(api_error)?;
        Ok(json!({"id": order_id, "status": "queued"}))
    }

    pub async fn metrics(&self) -> Value {
        match self.queue_counts().await {
            Ok(counts) => counts,
            Err(err) => json!({"error": self.error_text(&err)}),
        }
    }

    async fn queue_counts(&self) -> Result<Value, RedisError> {
        let pending: i64 = self.run(redis::cmd("LLEN").arg("orders"), true).await?;
        let processing: i64 = self
            .run(redis::cmd("LLEN").arg("orders:processing"), true)
            .await?;
        let failed: i64 = self
            .run(redis::cmd("LLEN").arg("orders:failed"), true)
            .await?;
        Ok(
            json!({"orders_pending": pending, "orders_processing": processing, "orders_failed": failed}),
        )
    }

    fn error_text(&self, error: &RedisError) -> String {
        if error.is_io_error() {
            let addr = &self.client.get_connection_info().addr;
            let message = error.to_string();
            if message.contains("Connection refused") {
                return format!("Error 111 connecting to {addr}. Connection refused.");
            }
            if message.contains("Name or service not known") {
                return format!("Error -2 connecting to {addr}. Name or service not known.");
            }
            if error.is_connection_dropped() {
                return "Connection closed by server.".into();
            }
            if error.is_timeout() {
                return "Timeout connecting to server".into();
            }
        }
        server_error(error)
    }
}

fn server_error(error: &RedisError) -> String {
    match (error.code(), error.detail()) {
        (
            Some(
                "ERR" | "OOM" | "EXECABORT" | "LOADING" | "NOSCRIPT" | "READONLY" | "NOPERM"
                | "NOAUTH" | "WRONGPASS",
            ),
            Some(detail),
        ) => detail.to_owned(),
        (Some(code), Some(detail)) if !detail.starts_with(code) => format!("{code} {detail}"),
        (_, Some(detail)) => detail.to_owned(),
        _ => error.to_string(),
    }
}

fn api_error(error: RedisError) -> ApiError {
    if error.is_io_error()
        || matches!(
            error.kind(),
            ErrorKind::AuthenticationFailed
                | ErrorKind::TypeError
                | ErrorKind::BusyLoadingError
                | ErrorKind::InvalidClientConfig
                | ErrorKind::ParseError
        )
        || matches!(error.code(), Some("NOAUTH" | "WRONGPASS"))
    {
        ApiError::internal(error)
    } else {
        log::error!("redis error: {}", server_error(&error));
        ApiError::Cache
    }
}
