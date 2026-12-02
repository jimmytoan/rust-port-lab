use crate::{ApiError, log};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    env,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, Semaphore},
    time::{sleep, timeout},
};
use tokio_postgres::{Client, Config, NoTls, Row, types::Type};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

pub struct Pool {
    config: Config,
    max: usize,
    wait: Duration,
    state: Mutex<PoolState>,
    available: Notify,
    slots: Semaphore,
}

#[derive(Default)]
struct PoolState {
    idle: VecDeque<Connection>,
    total: usize,
    growing: bool,
    waiters: usize,
    min_idle: usize,
}

struct Connection {
    client: Client,
    expires: Instant,
}

struct Interest<'a>(&'a Pool);
impl Drop for Interest<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().waiters -= 1;
    }
}

struct Lease<'a> {
    pool: &'a Arc<Pool>,
    conn: Option<Connection>,
    reusable: bool,
    _permit: tokio::sync::SemaphorePermit<'a>,
}
impl Deref for Lease<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.conn.as_ref().expect("checked out").client
    }
}
impl DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.conn.as_mut().expect("checked out").client
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let c = self.conn.take().expect("checked out");
        if self.reusable && !c.client.is_closed() && c.expires > Instant::now() {
            self.pool.state.lock().unwrap().idle.push_back(c);
            self.pool.available.notify_one();
        } else {
            // psycopg replaces broken or expired connections in the background.
            self.pool.spawn_connection(false);
        }
    }
}

impl Pool {
    pub fn from_env() -> Result<Arc<Self>, Box<dyn std::error::Error>> {
        let config = Config::new()
            .host(&env::var("DB_HOST")?)
            .port(
                env::var("DB_PORT")
                    .unwrap_or_else(|_| "5432".into())
                    .parse()?,
            )
            .dbname(&env::var("DB_NAME")?)
            .user(&env::var("DB_USER")?)
            .password(env::var("DB_PASSWORD")?)
            .connect_timeout(CONNECT_TIMEOUT)
            .to_owned();
        let max = env::var("DB_POOL_MAX")
            .unwrap_or_else(|_| "10".into())
            .parse()?;
        if !(1..=Semaphore::MAX_PERMITS).contains(&max) {
            return Err("invalid DB_POOL_MAX".into());
        }
        let seconds = env::var("DB_POOL_TIMEOUT")
            .unwrap_or_else(|_| "3".into())
            .parse::<f64>()?;
        let wait = Duration::try_from_secs_f64(seconds.max(0.0))?;
        Ok(Arc::new(Self {
            config,
            max,
            wait,
            state: Mutex::new(PoolState::default()),
            available: Notify::new(),
            slots: Semaphore::new(max),
        }))
    }

    pub fn start(self: &Arc<Self>) {
        self.state.lock().unwrap().total = 1;
        self.spawn_connection(false);
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(600)).await;
                let mut state = pool.state.lock().unwrap();
                // Retire at most one connection per interval if it stayed idle.
                if state.total > 1 && state.min_idle > 0 && state.idle.pop_front().is_some() {
                    state.total -= 1;
                }
                state.min_idle = state.idle.len();
            }
        });
    }

    fn spawn_connection(self: &Arc<Self>, growing: bool) {
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            let start = Instant::now();
            let mut delay = 1;
            loop {
                match pool.config.connect(NoTls).await {
                    Ok((client, connection)) => {
                        tokio::spawn(async move {
                            if let Err(e) = connection.await {
                                log(30, format_args!("database connection: {e}"));
                            }
                        });
                        let mut state = pool.state.lock().unwrap();
                        if growing {
                            state.growing = false;
                        }
                        state.idle.push_back(Connection {
                            client,
                            expires: Instant::now() + Duration::from_secs(3600),
                        });
                        pool.available.notify_one();
                        return;
                    }
                    Err(e) => log(30, format_args!("error connecting in 'pool-1': {e:?}")),
                }
                if start.elapsed() >= Duration::from_secs(300) {
                    let mut state = pool.state.lock().unwrap();
                    state.total -= 1;
                    if growing {
                        state.growing = false;
                    }
                    pool.available.notify_waiters();
                    return;
                }
                sleep(
                    Duration::from_secs(delay)
                        .min(Duration::from_secs(300).saturating_sub(start.elapsed())),
                )
                .await;
                delay *= 2;
            }
        });
    }

    async fn get(self: &Arc<Self>) -> Result<Lease<'_>, ApiError> {
        if !self.wait.is_zero() {
            let acquired = timeout(self.wait, async {
                let permit = self.slots.acquire().await.expect("pool never closed");
                self.state.lock().unwrap().waiters += 1;
                let _interest = Interest(self);
                loop {
                    let notified = self.available.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    {
                        let mut state = self.state.lock().unwrap();
                        let connection = state.idle.pop_front();
                        state.min_idle = state.min_idle.min(state.idle.len());
                        if state.waiters > state.idle.len() + usize::from(connection.is_some())
                            && state.total < self.max
                            && !state.growing
                        {
                            state.total += 1;
                            state.growing = true;
                            self.spawn_connection(true);
                        }
                        if let Some(conn) = connection {
                            return Lease {
                                pool: self,
                                conn: Some(conn),
                                reusable: true,
                                _permit: permit,
                            };
                        }
                    }
                    notified.await;
                }
            })
            .await;
            if let Ok(lease) = acquired {
                return Ok(lease);
            }
        }
        log(
            40,
            format_args!(
                "PoolTimeout: couldn't get a connection after {:.1} sec (pool max_size={})",
                self.wait.as_secs_f64(),
                self.max
            ),
        );
        Err(ApiError::PoolTimeout)
    }

    pub async fn products(self: &Arc<Self>, category: &str) -> Result<Value, ApiError> {
        // Psycopg rejects zero bytes before issuing a text parameter.
        let mut lease = self.get().await?;
        if category.contains('\0') {
            return Err(ApiError::internal("Postgres text parameter contains NUL"));
        }
        lease.reusable = false;
        let tx = lease.transaction().await.map_err(ApiError::internal)?;
        let result = tx.query_typed("SELECT id, name, price::double precision FROM products WHERE category = $1 ORDER BY products.price LIMIT 20", &[(&category, Type::TEXT)]).await;
        let rows = finish(tx, result).await;
        lease.reusable = rows.is_ok();
        drop(lease);
        Ok(Value::Array(
            rows?
                .iter()
                .map(|row| product_json(row, false))
                .collect::<Result<_, _>>()?,
        ))
    }

    pub async fn product(self: &Arc<Self>, pid: &str) -> Result<Option<Value>, ApiError> {
        let mut lease = self.get().await?;
        lease.reusable = false;
        let tx = lease.transaction().await.map_err(ApiError::internal)?;
        let result = async {
            tx.query_typed("SELECT pg_sleep(0.05)", &[]).await?;
            let sql = "SELECT id, name, price::double precision, category FROM products WHERE id = $1";
            let rows = if let Ok(x) = pid.parse::<i16>() {
                tx.query_typed(sql, &[(&x, Type::INT2)]).await?
            } else if let Ok(x) = pid.parse::<i32>() {
                tx.query_typed(sql, &[(&x, Type::INT4)]).await?
            } else if let Ok(x) = pid.parse::<i64>() {
                tx.query_typed(sql, &[(&x, Type::INT8)]).await?
            } else {
                tx.query_typed("SELECT id, name, price::double precision, category FROM products WHERE id = $1::text::numeric", &[(&pid, Type::TEXT)]).await?
            };
            Ok(rows)
        }.await;
        let rows = finish(tx, result).await;
        lease.reusable = rows.is_ok();
        drop(lease);
        rows?.first().map(|r| product_json(r, true)).transpose()
    }
}

async fn finish(
    tx: tokio_postgres::Transaction<'_>,
    rows: Result<Vec<Row>, tokio_postgres::Error>,
) -> Result<Vec<Row>, ApiError> {
    match rows {
        Ok(rows) => {
            tx.commit().await.map_err(ApiError::internal)?;
            Ok(rows)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(ApiError::internal(e))
        }
    }
}

fn product_json(row: &Row, detail: bool) -> Result<Value, ApiError> {
    let id = row.try_get::<_, i64>(0).map_err(ApiError::internal)?;
    let name = row.try_get::<_, &str>(1).map_err(ApiError::internal)?;
    let price = row.try_get::<_, f64>(2).map_err(ApiError::internal)?;
    if !price.is_finite() {
        return Err(ApiError::internal("non-finite product price"));
    }
    let mut value = json!({"id": id, "name": name, "price": price});
    if detail {
        value["category"] = json!(row.try_get::<_, &str>(3).map_err(ApiError::internal)?);
    }
    Ok(value)
}
