use serde::Serialize;
use std::{
    collections::VecDeque,
    env,
    error::Error,
    fmt::Write,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::{
    Client, Config, NoTls, Statement,
    types::{FromSql, Type},
};

pub struct Pool {
    config: Config,
    idle: Mutex<VecDeque<Connection>>,
    permits: Arc<Semaphore>,
    pub timeout: Duration,
    pub max: usize,
}

struct Connection {
    client: Client,
    list: Option<Statement>,
    get: Option<Statement>,
    created: Instant,
}

pub struct Lease {
    conn: Option<Connection>,
    pool: Arc<Pool>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Pool {
    pub fn from_env() -> Result<Arc<Self>, Box<dyn Error>> {
        let mut config = Config::new();
        config
            .host(&env::var("DB_HOST")?)
            .port(super::setting("DB_PORT", "5432").trim().parse()?)
            .dbname(&env::var("DB_NAME")?)
            .user(&env::var("DB_USER")?)
            .password(env::var("DB_PASSWORD")?)
            .connect_timeout(Duration::from_secs(2));
        let max = super::setting("DB_POOL_MAX", "10").trim().parse()?;
        if max == 0 || max > Semaphore::MAX_PERMITS {
            return Err("invalid DB_POOL_MAX".into());
        }
        let timeout =
            Duration::try_from_secs_f64(super::setting("DB_POOL_TIMEOUT", "3").trim().parse()?)?;
        Ok(Arc::new(Self {
            config,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(Semaphore::new(max)),
            timeout,
            max,
        }))
    }

    async fn connect(&self) -> Option<Connection> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        let mut delay = Duration::from_secs(1);
        loop {
            match tokio::time::timeout(Duration::from_secs(2), self.config.connect(NoTls)).await {
                Ok(Ok((client, socket))) => {
                    tokio::spawn(async move {
                        if let Err(err) = socket.await {
                            super::log(20, format_args!("database connection closed: {err}"));
                        }
                    });
                    return Some(Connection {
                        client,
                        list: None,
                        get: None,
                        created: Instant::now(),
                    });
                }
                Ok(Err(err)) => super::log(30, format_args!("error connecting to database: {err}")),
                Err(err) => super::log(30, format_args!("database connect timeout: {err}")),
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            tokio::time::sleep_until(deadline.min(now + delay)).await;
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }

    pub fn start(self: &Arc<Self>) {
        // Reserve the minimum connection before accepting traffic, but connect
        // in the background so the health endpoint is never gated on PostgreSQL.
        if let Ok(permit) = self.permits.clone().try_acquire_owned() {
            self.replenish(permit);
        }
        let pool = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(600)).await;
                let mut idle = pool.idle.lock().expect("pool mutex");
                if idle.len() > 1 {
                    idle.pop_front();
                }
            }
        });
    }

    fn replenish(self: &Arc<Self>, permit: OwnedSemaphorePermit) {
        let pool = self.clone();
        tokio::spawn(async move {
            if let Some(conn) = pool.connect().await {
                pool.idle.lock().expect("pool mutex").push_back(conn);
            }
            drop(permit);
        });
    }

    pub async fn acquire(self: &Arc<Self>) -> Result<Lease, super::Fault> {
        tokio::time::timeout(self.timeout, async {
            let permit = self
                .permits
                .clone()
                .acquire_owned()
                .await
                .map_err(super::Fault::internal)?;
            let conn = self.idle.lock().expect("pool mutex").pop_front();
            let conn = match conn {
                // psycopg does not ping on checkout: the first use of a dead
                // idle connection fails in SQL, not with PoolTimeout.
                Some(conn) => conn,
                None => self.connect().await.ok_or(super::Fault::PoolTimeout)?,
            };
            Ok(Lease {
                conn: Some(conn),
                pool: self.clone(),
                permit: Some(permit),
            })
        })
        .await
        .map_err(|_| super::Fault::PoolTimeout)?
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if !conn.client.is_closed() && conn.created.elapsed() < Duration::from_secs(3600) {
                self.pool.idle.lock().expect("pool mutex").push_back(conn);
            } else if let Some(permit) = self.permit.take() {
                drop(conn);
                self.pool.replenish(permit);
            }
        }
    }
}

#[derive(Serialize)]
pub struct Product {
    id: i64,
    name: String,
    #[serde(serialize_with = "crate::pyjson::serialize_float")]
    price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    category: Option<String>,
}

fn product(row: tokio_postgres::Row, has_category: bool) -> Result<Product, super::Fault> {
    let price: Price = row.try_get(2)?;
    if !price.0.is_finite() {
        return Err(super::Fault::internal("non-finite price"));
    }
    Ok(Product {
        id: row.try_get(0)?,
        name: row.try_get(1)?,
        price: price.0,
        category: if has_category {
            Some(row.try_get(3)?)
        } else {
            None
        },
    })
}

impl Lease {
    pub async fn products(&mut self, category: &str) -> Result<Vec<Product>, super::Fault> {
        let conn = self.conn.as_mut().expect("active lease");
        let tx = conn.client.transaction().await?;
        let stmt = match &conn.list {
            Some(stmt) => stmt,
            None => conn.list.insert(tx.prepare("SELECT id, name, price FROM products WHERE category = $1 ORDER BY price LIMIT 20").await?),
        };
        let rows = tx.query(stmt, &[&category]).await?;
        tx.commit().await?;
        rows.into_iter().map(|row| product(row, false)).collect()
    }

    pub async fn product(&mut self, pid: &str) -> Result<Option<Product>, super::Fault> {
        let conn = self.conn.as_mut().expect("active lease");
        let tx = conn.client.transaction().await?;
        tx.batch_execute("SELECT pg_sleep(0.05)").await?;
        let row = if let Ok(id) = pid.parse::<i64>() {
            let stmt = match &conn.get {
                Some(stmt) => stmt,
                None => conn.get.insert(
                    tx.prepare("SELECT id, name, price, category FROM products WHERE id = $1")
                        .await?,
                ),
            };
            tx.query_opt(stmt, &[&id]).await?
        } else {
            // psycopg sends integers larger than bigint as numeric.
            tx.query_opt(
                "SELECT id, name, price, category FROM products WHERE id = $1::text::numeric",
                &[&pid],
            )
            .await?
        };
        tx.commit().await?;
        row.map(|row| product(row, true)).transpose()
    }
}

// PostgreSQL binary numeric stores base-10000 digits with a signed group weight.
// Parse a decimal string once to avoid a second rounding step in decimal -> f64.
struct Price(f64);
impl<'a> FromSql<'a> for Price {
    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let read = |i| -> Result<u16, Box<dyn Error + Sync + Send>> {
            Ok(u16::from_be_bytes(
                raw.get(i..i + 2).ok_or("short numeric field")?.try_into()?,
            ))
        };
        let n = usize::from(read(0)?);
        let weight = read(2)? as i16;
        let sign = match read(4)? {
            0 => "",
            0x4000 => "-",
            _ => return Err("non-finite numeric field".into()),
        };
        if n == 0 {
            return Ok(Self(0.0));
        }
        let mut digits = sign.to_owned();
        for i in 0..n {
            write!(digits, "{:04}", read(8 + i * 2)?)?;
        }
        write!(digits, "e{}", 4 * (i32::from(weight) + 1 - n as i32))?;
        Ok(Self(digits.parse()?))
    }
}
