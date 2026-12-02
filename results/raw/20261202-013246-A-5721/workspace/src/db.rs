use std::time::Duration;

use bb8::{ManageConnection, Pool, RunError};
use serde_json::{Value, json};
use tokio_postgres::{Client, Config, NoTls, Row, types::Type};

use crate::{ApiError, env_default, log};

pub struct Db {
    pool: Pool<Manager>,
    max: u32,
    wait: f64,
}

struct Manager(Config);

impl ManageConnection for Manager {
    type Connection = Client;
    type Error = ApiError;

    async fn connect(&self) -> Result<Client, ApiError> {
        let (client, connection) =
            tokio::time::timeout(Duration::from_secs(2), self.0.connect(NoTls))
                .await
                .map_err(ApiError::internal)?
                .map_err(ApiError::internal)?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                log(30, &format!("database connection closed: {error}"));
            }
        });
        Ok(client)
    }

    async fn is_valid(&self, _: &mut Client) -> Result<(), ApiError> {
        Ok(())
    }
    fn has_broken(&self, client: &mut Client) -> bool {
        client.is_closed()
    }
}

#[derive(Debug)]
struct ConnectErrors;
impl bb8::ErrorSink<ApiError> for ConnectErrors {
    fn sink(&self, error: ApiError) {
        log(30, &format!("error connecting in 'pool-1': {error:?}"));
    }
    fn boxed_clone(&self) -> Box<dyn bb8::ErrorSink<ApiError>> {
        Box::new(Self)
    }
}

impl Db {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let host = std::env::var("DB_HOST")?;
        let max = env_default("DB_POOL_MAX", "10").trim().parse()?;
        let wait: f64 = env_default("DB_POOL_TIMEOUT", "3").trim().parse()?;
        let config = Config::new()
            .host(&host)
            .port(env_default("DB_PORT", "5432").trim().parse()?)
            .dbname(&std::env::var("DB_NAME")?)
            .user(&std::env::var("DB_USER")?)
            .password(std::env::var("DB_PASSWORD")?)
            .connect_timeout(Duration::from_secs(2))
            .clone();
        let wait_duration = Duration::try_from_secs_f64(wait.max(0.0))?;
        let pool = Pool::builder()
            .min_idle(1)
            .max_size(max)
            .connection_timeout(wait_duration.max(Duration::from_micros(1)))
            .idle_timeout(Some(Duration::from_secs(600)))
            .max_lifetime(Some(Duration::from_secs(3600)))
            // Like psycopg_pool, check the result of the actual query, not a preflight query.
            .test_on_check_out(false)
            .error_sink(Box::new(ConnectErrors))
            .build_unchecked(Manager(config));
        log(20, &format!("api started pool_max={max} db_host={host}"));
        Ok(Self { pool, max, wait })
    }

    async fn checkout(&self) -> Result<bb8::PooledConnection<'_, Manager>, ApiError> {
        self.pool.get().await.map_err(|e| match e {
            RunError::TimedOut => {
                log(
                    40,
                    &format!(
                        "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                        self.wait, self.max
                    ),
                );
                ApiError::Busy
            }
            RunError::User(e) => e,
        })
    }

    pub async fn products(&self, category: &str) -> Result<Value, ApiError> {
        let rows = self.checkout().await?.query_typed(
            "SELECT id, name, price::text FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
            &[(&category, Type::TEXT)],
        ).await.map_err(ApiError::internal)?;
        rows.iter().map(|row| product_json(row, false)).collect()
    }

    pub async fn product(&self, pid: &str) -> Result<Option<Value>, ApiError> {
        let mut client = self.checkout().await?;
        let tx = client.transaction().await.map_err(ApiError::internal)?;
        tx.simple_query("SELECT pg_sleep(0.05)")
            .await
            .map_err(ApiError::internal)?;
        let row = if let Ok(id) = pid.parse::<i64>() {
            tx.query_typed(
                "SELECT id, name, price::text, category FROM products WHERE id = $1",
                &[(&id, Type::INT8)],
            )
            .await
        } else {
            // Python's int is not capped at BIGINT; psycopg sends larger values as NUMERIC.
            tx.query_typed(
                "SELECT id, name, price::text, category FROM products WHERE id = $1::text::numeric",
                &[(&pid, Type::TEXT)],
            )
            .await
        }
        .map_err(ApiError::internal)?
        .into_iter()
        .next();
        tx.commit().await.map_err(ApiError::internal)?;
        drop(client);
        row.as_ref().map(|r| product_json(r, true)).transpose()
    }
}

fn product_json(row: &Row, with_category: bool) -> Result<Value, ApiError> {
    let id = row.try_get::<_, i64>(0).map_err(ApiError::internal)?;
    let name = row.try_get::<_, &str>(1).map_err(ApiError::internal)?;
    let price = row
        .try_get::<_, &str>(2)
        .map_err(ApiError::internal)?
        .parse::<f64>()
        .map_err(ApiError::internal)?;
    if !price.is_finite() {
        return Err(ApiError::internal("non-finite product price"));
    }
    let mut item = json!({"id": id, "name": name, "price": price});
    if with_category {
        item["category"] = json!(row.try_get::<_, &str>(3).map_err(ApiError::internal)?);
    }
    Ok(item)
}
