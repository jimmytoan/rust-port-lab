use std::{env, time::Duration};

use bb8::{ManageConnection, Pool, RunError};
use serde_json::{Value, json};
use tokio_postgres::{Client, Config, NoTls, Row, types::Type};

use crate::ApiError;

pub struct Manager(Config);

impl ManageConnection for Manager {
    type Connection = Client;
    type Error = tokio_postgres::Error;

    async fn connect(&self) -> Result<Client, Self::Error> {
        let (client, connection) = self.0.connect(NoTls).await?;
        tokio::spawn(async move {
            if let Err(err) = connection.await {
                log::warn!("postgres connection: {err}");
            }
        });
        Ok(client)
    }

    async fn is_valid(&self, client: &mut Client) -> Result<(), Self::Error> {
        // psycopg does not run a validation query on checkout.
        client.check_connection().await
    }

    fn has_broken(&self, client: &mut Client) -> bool {
        client.is_closed()
    }
}

#[derive(Debug)]
struct PoolLog;

impl bb8::ErrorSink<tokio_postgres::Error> for PoolLog {
    fn sink(&self, error: tokio_postgres::Error) {
        // Connection failures should be visible even if nobody is polling products.
        log::warn!(
            "error connecting in 'pool-1': {error} (cause: {:?})",
            std::error::Error::source(&error)
        );
    }

    fn boxed_clone(&self) -> Box<dyn bb8::ErrorSink<tokio_postgres::Error>> {
        Box::new(Self)
    }
}

pub struct Database {
    pool: Pool<Manager>,
    pub max: u32,
    pub timeout: Duration,
    pub host: String,
}

impl Database {
    pub fn new() -> Self {
        let host = env::var("DB_HOST").expect("DB_HOST");
        let max = crate::env_or("DB_POOL_MAX", "10")
            .trim()
            .parse()
            .expect("DB_POOL_MAX");
        let timeout = Duration::from_secs_f64(
            crate::env_or("DB_POOL_TIMEOUT", "3")
                .trim()
                .parse()
                .expect("DB_POOL_TIMEOUT"),
        );
        let mut config = Config::new();
        if host.starts_with('/') {
            config.host_path(&host);
        } else {
            config.host(&host);
        }
        config
            .port(crate::env_or("DB_PORT", "5432").parse().expect("DB_PORT"))
            .dbname(&env::var("DB_NAME").expect("DB_NAME"))
            .user(&env::var("DB_USER").expect("DB_USER"))
            .password(env::var("DB_PASSWORD").expect("DB_PASSWORD"))
            .connect_timeout(Duration::from_secs(2));
        let pool = Pool::builder()
            .max_size(max)
            .min_idle(Some(1))
            .connection_timeout(timeout)
            .test_on_check_out(false)
            .max_lifetime(Some(Duration::from_secs(3600)))
            .idle_timeout(Some(Duration::from_secs(600)))
            .error_sink(Box::new(PoolLog))
            .build_unchecked(Manager(config));
        Self {
            pool,
            max,
            timeout,
            host,
        }
    }

    async fn get(&self) -> Result<bb8::PooledConnection<'_, Manager>, ApiError> {
        self.pool.get().await.map_err(|err| match err {
            RunError::TimedOut => {
                log::error!(
                    "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    self.timeout.as_secs_f64(),
                    self.max
                );
                ApiError::Busy
            }
            RunError::User(err) => ApiError::internal(err),
        })
    }

    pub async fn products(&self, category: &str) -> Result<Value, ApiError> {
        let mut conn = self.get().await?;
        let tx = conn.transaction().await.map_err(ApiError::internal)?;
        let rows = tx.query_typed(
            "SELECT id::bigint, name, price::text FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
            &[(&category, Type::TEXT)],
        ).await.map_err(ApiError::internal)?;
        tx.commit().await.map_err(ApiError::internal)?;
        rows.iter().map(|row| as_product(row, false)).collect()
    }

    pub async fn product(&self, id: &str) -> Result<Option<Value>, ApiError> {
        let mut conn = self.get().await?;
        let tx = conn.transaction().await.map_err(ApiError::internal)?;
        tx.simple_query("SELECT pg_sleep(0.05)")
            .await
            .map_err(ApiError::internal)?;
        let row = if let Ok(id) = id.parse::<i64>() {
            tx.query_typed_opt(
                "SELECT id::bigint, name, price::text, category FROM products WHERE id = $1",
                &[(&id, Type::INT8)],
            ).await
        } else {
            // Python ints need not fit in an int8. Compare these as an exact numeric.
            tx.query_typed_opt(
                "SELECT id::bigint, name, price::text, category FROM products WHERE id = $1::text::numeric",
                &[(&id, Type::TEXT)],
            ).await
        }.map_err(ApiError::internal)?;
        tx.commit().await.map_err(ApiError::internal)?;
        row.as_ref().map(|row| as_product(row, true)).transpose()
    }
}

fn as_product(row: &Row, detail: bool) -> Result<Value, ApiError> {
    let id: i64 = row.try_get(0).map_err(ApiError::internal)?;
    let name: Option<&str> = row.try_get(1).map_err(ApiError::internal)?;
    let price: &str = row.try_get(2).map_err(ApiError::internal)?;
    let price: f64 = price.parse().map_err(ApiError::internal)?;
    if !price.is_finite() {
        return Err(ApiError::internal("non-finite product price"));
    }
    let mut value = json!({"id": id, "name": name, "price": price});
    if detail {
        let category: Option<&str> = row.try_get(3).map_err(ApiError::internal)?;
        value["category"] = json!(category);
    }
    Ok(value)
}
