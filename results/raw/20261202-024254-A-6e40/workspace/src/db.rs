use std::{env, time::Duration};

use bb8::{ManageConnection, Pool};
use serde_json::{Value, json};
use tokio_postgres::{Client, Config, NoTls, Row};

use crate::{Failure, LogLevel, config, log};

type DbError = Box<dyn std::error::Error + Send + Sync>;

pub struct Postgres(Config);

impl ManageConnection for Postgres {
    type Connection = Client;
    type Error = DbError;

    async fn connect(&self) -> Result<Client, DbError> {
        let attempt = tokio::time::timeout(Duration::from_secs(2), self.0.connect(NoTls)).await;
        let (client, driver) = match attempt {
            Ok(Ok(connection)) => connection,
            Ok(Err(err)) => {
                log(
                    LogLevel::Warning,
                    format_args!("error connecting to database: {err}"),
                );
                return Err(err.into());
            }
            Err(err) => {
                log(
                    LogLevel::Warning,
                    format_args!("error connecting to database: {err}"),
                );
                return Err(err.into());
            }
        };
        tokio::spawn(async move {
            if let Err(err) = driver.await {
                log(
                    LogLevel::Warning,
                    format_args!("database connection lost: {err}"),
                );
            }
        });
        Ok(client)
    }

    async fn is_valid(&self, conn: &mut Client) -> Result<(), DbError> {
        conn.check_connection().await?;
        Ok(())
    }

    fn has_broken(&self, conn: &mut Client) -> bool {
        conn.is_closed()
    }
}

#[derive(Clone)]
pub struct Db {
    pool: Pool<Postgres>,
    max: u32,
    timeout: f64,
}

impl Db {
    pub fn open() -> Result<Self, DbError> {
        let max = config("DB_POOL_MAX", "10").parse()?;
        let timeout: f64 = config("DB_POOL_TIMEOUT", "3").parse()?;
        let host = env::var("DB_HOST")?;
        let mut pg = Config::new();
        pg.host(&host)
            .port(config("DB_PORT", "5432").parse()?)
            .dbname(&env::var("DB_NAME")?)
            .user(&env::var("DB_USER")?)
            .password(env::var("DB_PASSWORD")?)
            .connect_timeout(Duration::from_secs(2));
        let pool = Pool::builder()
            .min_idle(Some(1))
            .max_size(max)
            .max_lifetime(Some(Duration::from_secs(3600)))
            .connection_timeout(Duration::try_from_secs_f64(timeout.max(0.000_001))?)
            .test_on_check_out(false)
            .build_unchecked(Postgres(pg));
        log(
            LogLevel::Info,
            format_args!("api started pool_max={max} db_host={host}"),
        );
        Ok(Self { pool, max, timeout })
    }

    async fn connection(&self) -> Result<bb8::PooledConnection<'_, Postgres>, Failure> {
        self.pool.get().await.map_err(|_| {
            log(
                LogLevel::Error,
                format_args!(
                    "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                    self.timeout, self.max
                ),
            );
            Failure::DbBusy
        })
    }

    pub async fn products(&self, category: &str) -> Result<Value, Failure> {
        let rows = {
            let mut conn = self.connection().await?;
            let tx = conn.transaction().await?;
            let rows = tx.query(
                "SELECT id, name, price::text FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
                &[&category],
            ).await?;
            tx.commit().await?;
            rows
        };
        Ok(Value::Array(
            rows.iter()
                .map(|row| product_json(row, false))
                .collect::<Result<_, _>>()?,
        ))
    }

    pub async fn product(&self, pid: Option<i64>) -> Result<Option<Value>, Failure> {
        let row = {
            let mut conn = self.connection().await?;
            let tx = conn.transaction().await?;
            tx.execute("SELECT pg_sleep(0.05)", &[]).await?;
            // The key's column is bigint. Larger integers cannot match a row.
            let row = match pid {
                Some(pid) => {
                    tx.query_opt(
                        "SELECT id, name, price::text, category FROM products WHERE id = $1",
                        &[&pid],
                    )
                    .await?
                }
                None => None,
            };
            tx.commit().await?;
            row
        };
        row.as_ref().map(|r| product_json(r, true)).transpose()
    }
}

fn product_json(row: &Row, with_category: bool) -> Result<Value, Failure> {
    let price: f64 = row.try_get::<_, &str>(2)?.parse()?;
    if !price.is_finite() {
        return Err(Failure::internal(
            "Out of range float values are not JSON compliant",
        ));
    }
    let mut value = json!({
        "id": row.try_get::<_, i64>(0)?,
        "name": row.try_get::<_, Option<&str>>(1)?,
        "price": price,
    });
    if with_category {
        value["category"] = json!(row.try_get::<_, Option<&str>>(3)?);
    }
    Ok(value)
}
