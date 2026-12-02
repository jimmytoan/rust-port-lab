use crate::{ApiError, log};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};
use tokio_postgres::{Client, Config, NoTls, Row, types::Type};

pub struct Pool {
    config: Config,
    max: usize,
    wait: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    size: usize,
    low_water: usize,
    growing: bool,
    idle: VecDeque<Connection>,
    waiting: VecDeque<oneshot::Sender<Lease>>,
}

struct Connection {
    client: Client,
    expires: Instant,
}

impl Pool {
    pub fn open(config: Config, max: usize, wait: Duration) -> Arc<Self> {
        let pool = Arc::new(Self {
            config,
            max,
            wait,
            state: Mutex::new(State {
                size: 1,
                ..State::default()
            }),
        });
        pool.connect(false);
        let weak = Arc::downgrade(&pool);
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(600)).await;
                let Some(pool) = weak.upgrade() else { break };
                let mut state = pool.state.lock().unwrap();
                let prev = state.low_water;
                state.low_water = state.idle.len();
                if prev > 0 && state.size > 1 && state.idle.pop_front().is_some() {
                    state.size -= 1;
                    state.low_water -= 1;
                }
            }
        });
        pool
    }

    fn connect(self: &Arc<Self>, growing: bool) {
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(300);
            let mut delay = 1;
            loop {
                match timeout(Duration::from_secs(2), pool.config.connect(NoTls)).await {
                    Ok(Ok((client, driver))) => {
                        tokio::spawn(async move {
                            let _ = driver.await;
                        });
                        let expiry = 3420
                            + (u64::from_le_bytes(
                                *uuid::Uuid::new_v4().as_bytes().first_chunk::<8>().unwrap(),
                            ) % 181);
                        let mut state = pool.state.lock().unwrap();
                        pool.offer(
                            &mut state,
                            Connection {
                                client,
                                expires: Instant::now() + Duration::from_secs(expiry),
                            },
                        );
                        if growing {
                            state.growing = false;
                            pool.grow(&mut state);
                        }
                        break;
                    }
                    other => {
                        let msg = match other {
                            Ok(Err(e)) => e.to_string(),
                            _ => "connection timed out".into(),
                        };
                        log(30, &format!("error connecting in pool: {msg}"));
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            let mut state = pool.state.lock().unwrap();
                            state.size -= 1;
                            if growing {
                                state.growing = false;
                            }
                            break;
                        }
                        sleep(remaining.min(Duration::from_secs(delay))).await;
                        delay *= 2;
                    }
                }
            }
        });
    }

    fn grow(self: &Arc<Self>, s: &mut State) {
        s.waiting.retain(|sender| !sender.is_closed());
        if s.size < self.max && !s.growing && !s.waiting.is_empty() {
            s.size += 1;
            s.growing = true;
            self.connect(true);
        }
    }

    fn offer(self: &Arc<Self>, s: &mut State, mut conn: Connection) {
        while let Some(next) = s.waiting.pop_front() {
            match next.send(Lease {
                pool: self.clone(),
                conn: Some(conn),
            }) {
                Ok(()) => return,
                Err(mut lease) => conn = lease.conn.take().expect("undelivered connection"),
            }
        }
        s.idle.push_back(conn);
    }

    async fn checkout(self: &Arc<Self>) -> Result<Lease, ApiError> {
        if self.wait.is_zero() {
            return Err(ApiError::DbBusy);
        }
        let recv = {
            let mut state = self.state.lock().unwrap();
            if let Some(conn) = state.idle.pop_front() {
                state.low_water = state.low_water.min(state.idle.len());
                return Ok(Lease {
                    pool: self.clone(),
                    conn: Some(conn),
                });
            }
            let (send, recv) = oneshot::channel();
            state.waiting.push_back(send);
            self.grow(&mut state);
            recv
        };
        timeout(self.wait, recv)
            .await
            .map_err(|_| ApiError::DbBusy)?
            .map_err(ApiError::internal)
    }

    pub async fn products(self: &Arc<Self>, category: &str) -> Result<Value, ApiError> {
        let mut lease = self.checkout().await?;
        let tx = lease.client().transaction().await?;
        // Preserve the numeric sort (the cast only converts the result column).
        let rows = tx.query_typed("SELECT id, name, price::text FROM products WHERE category = $1 ORDER BY products.price LIMIT 20", &[(&category, Type::TEXT)]).await?;
        tx.commit().await?;
        rows.iter()
            .map(|row| product_row(row, false))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array)
    }

    pub async fn product(self: &Arc<Self>, pid: &str) -> Result<Option<Value>, ApiError> {
        let mut lease = self.checkout().await?;
        let tx = lease.client().transaction().await?;
        tx.batch_execute("SELECT pg_sleep(0.05)").await?;
        const SQL: &str = "SELECT id, name, price::text, category FROM products WHERE id = $1";
        let row = if let Ok(id) = pid.parse::<i16>() {
            tx.query_typed(SQL, &[(&id, Type::INT2)]).await?
        } else if let Ok(id) = pid.parse::<i32>() {
            tx.query_typed(SQL, &[(&id, Type::INT4)]).await?
        } else if let Ok(id) = pid.parse::<i64>() {
            tx.query_typed(SQL, &[(&id, Type::INT8)]).await?
        } else {
            tx.query_typed("SELECT id, name, price::text, category FROM products WHERE id = ($1::text)::numeric", &[(&pid, Type::TEXT)]).await?
        };
        tx.commit().await?;
        row.first().map(|r| product_row(r, true)).transpose()
    }
}

struct Lease {
    pool: Arc<Pool>,
    conn: Option<Connection>,
}

impl Lease {
    fn client(&mut self) -> &mut Client {
        &mut self.conn.as_mut().expect("leased connection").client
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else { return };
        if conn.client.is_closed() || conn.expires <= Instant::now() {
            self.pool.connect(false);
        } else {
            self.pool.offer(&mut self.pool.state.lock().unwrap(), conn);
        }
    }
}

fn product_row(row: &Row, with_category: bool) -> Result<Value, ApiError> {
    let id: i64 = row.try_get(0)?;
    let name: &str = row.try_get(1)?;
    let price: &str = row.try_get(2)?;
    let price = price.parse::<f64>().map_err(ApiError::internal)?;
    if !price.is_finite() {
        return Err(ApiError::internal("nonfinite product price"));
    }
    let mut product = json!({"id":id,"name":name,"price":price});
    if with_category {
        product["category"] = Value::String(row.try_get(3)?);
    }
    Ok(product)
}
