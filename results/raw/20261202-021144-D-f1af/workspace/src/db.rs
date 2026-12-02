use bytes::BytesMut;
use serde::Serialize;
use std::{
    collections::VecDeque,
    env,
    error::Error,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use tokio_postgres::{
    Client, Config, NoTls, Row, Statement,
    types::{Format, FromSql, IsNull, ToSql, Type},
};

pub type Failure = Box<dyn Error + Send + Sync>;
const LIST: &str =
    "SELECT id, name, price FROM products WHERE category = $1 ORDER BY price LIMIT 20";
const ITEM: &str = "SELECT id, name, price, category FROM products WHERE id = $1";

#[derive(Default)]
struct Queue {
    idle: VecDeque<Connection>,
    waiting: VecDeque<oneshot::Sender<Lease>>,
    allocated: usize,
    growing: bool,
    min_idle: usize,
}

pub struct Pool {
    config: Config,
    max: usize,
    timeout: Duration,
    queue: Mutex<Queue>,
}

struct Connection {
    client: Client,
    expires: Instant,
    // One entry per statement/parameter type, like psycopg's auto-prepare cache.
    statements: Vec<(&'static str, Type, usize, Option<Statement>)>,
}

pub struct Lease {
    pool: Arc<Pool>,
    conn: Option<Connection>,
}

impl Pool {
    pub fn new() -> Result<Arc<Self>, Failure> {
        let mut config = Config::new();
        config
            .host(&env::var("DB_HOST")?)
            .port(
                env::var("DB_PORT")
                    .unwrap_or_else(|_| "5432".into())
                    .parse()?,
            )
            .dbname(&env::var("DB_NAME")?)
            .user(&env::var("DB_USER")?)
            .password(env::var("DB_PASSWORD")?)
            .connect_timeout(Duration::from_secs(2));
        let max = env::var("DB_POOL_MAX")
            .unwrap_or_else(|_| "10".into())
            .trim()
            .parse()?;
        if max == 0 {
            return Err("DB_POOL_MAX must be at least 1".into());
        }
        let seconds: f64 = env::var("DB_POOL_TIMEOUT")
            .unwrap_or_else(|_| "3".into())
            .trim()
            .parse()?;
        let timeout = Duration::try_from_secs_f64(seconds.max(0.0))?;
        let pool = Arc::new(Self {
            config,
            max,
            timeout,
            queue: Mutex::new(Queue {
                allocated: 1,
                ..Queue::default()
            }),
        });
        pool.connect(false);
        let weak = Arc::downgrade(&pool);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(600)).await;
                let Some(pool) = weak.upgrade() else { break };
                let mut queue = pool.queue.lock().unwrap();
                let unused = queue.min_idle;
                queue.min_idle = queue.idle.len();
                if queue.allocated > 1 && unused > 0 && queue.idle.pop_front().is_some() {
                    queue.allocated -= 1;
                    queue.min_idle -= 1;
                }
            }
        });
        Ok(pool)
    }

    pub async fn get(self: &Arc<Self>) -> Option<Lease> {
        if self.timeout.is_zero() {
            return None;
        }
        let rx = {
            let mut q = self.queue.lock().unwrap();
            if let Some(conn) = q.idle.pop_front() {
                q.min_idle = q.min_idle.min(q.idle.len());
                // psycopg_pool has no checkout health probe. An idle socket
                // lost since its last successful use fails the first request
                // that draws it; replacement happens on return.
                return Some(Lease {
                    pool: self.clone(),
                    conn: Some(conn),
                });
            }
            let (tx, rx) = oneshot::channel();
            q.waiting.retain(|w| !w.is_closed());
            q.waiting.push_back(tx);
            self.maybe_grow(&mut q);
            rx
        };
        tokio::time::timeout(self.timeout, rx).await.ok()?.ok()
    }

    fn maybe_grow(self: &Arc<Self>, q: &mut Queue) {
        if q.allocated < self.max && !q.growing && q.waiting.iter().any(|w| !w.is_closed()) {
            q.allocated += 1;
            q.growing = true;
            self.connect(true);
        }
    }

    fn connect(self: &Arc<Self>, growing: bool) {
        let pool = self.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            let mut delay = Duration::from_secs(1);
            let conn = loop {
                match pool.config.connect(NoTls).await {
                    Ok((client, io)) => {
                        tokio::spawn(async move {
                            if let Err(e) = io.await {
                                crate::log(30, format_args!("database connection: {e}"));
                            }
                        });
                        break Some(Connection {
                            client,
                            expires: Instant::now() + Duration::from_secs(3420),
                            statements: Vec::new(),
                        });
                    }
                    Err(e) => {
                        crate::log(30, format_args!("database connection failed: {e}"));
                        let remaining = Duration::from_secs(300).saturating_sub(start.elapsed());
                        if remaining.is_zero() {
                            break None;
                        }
                        tokio::time::sleep(delay.min(remaining)).await;
                        delay *= 2;
                    }
                }
            };
            let mut q = pool.queue.lock().unwrap();
            if growing {
                q.growing = false;
            }
            if let Some(conn) = conn {
                pool.put(&mut q, conn);
                pool.maybe_grow(&mut q);
            } else {
                q.allocated -= 1;
            }
        });
    }

    fn put(self: &Arc<Self>, q: &mut Queue, mut conn: Connection) {
        while let Some(waiter) = q.waiting.pop_front() {
            if waiter.is_closed() {
                continue;
            }
            match waiter.send(Lease {
                pool: self.clone(),
                conn: Some(conn),
            }) {
                Ok(()) => return,
                Err(mut lease) => conn = lease.conn.take().expect("undelivered connection"),
            }
        }
        q.idle.push_back(conn);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // Cancellation may leave a transaction active. Discard the socket in
        // that case instead of exposing its transaction to the next request.
        if self.conn.take().is_some() {
            self.pool.connect(false);
        }
    }
}

impl Lease {
    async fn query(
        mut self,
        item: bool,
        query: &'static str,
        arg: &(dyn ToSql + Sync),
        ty: Type,
    ) -> Result<Vec<Row>, Failure> {
        let conn = self.conn.as_mut().expect("live connection lease");
        let result: Result<_, tokio_postgres::Error> = async {
            conn.client
                .batch_execute(if item {
                    "BEGIN; SELECT pg_sleep(0.05)"
                } else {
                    "BEGIN"
                })
                .await?;
            let index = conn
                .statements
                .iter()
                .position(|(sql, t, _, _)| *sql == query && *t == ty)
                .unwrap_or_else(|| {
                    conn.statements.push((query, ty.clone(), 0, None));
                    conn.statements.len() - 1
                });
            let (_, _, calls, statement) = &mut conn.statements[index];
            let rows = if *calls >= 5 {
                if statement.is_none() {
                    *statement = Some(
                        conn.client
                            .prepare_typed(query, std::slice::from_ref(&ty))
                            .await?,
                    );
                }
                conn.client
                    .query(statement.as_ref().expect("prepared statement"), &[arg])
                    .await?
            } else {
                conn.client.query_typed(query, &[(arg, ty)]).await?
            };
            *calls += 1;
            conn.client.batch_execute("COMMIT").await?;
            Ok(rows)
        }
        .await;
        let clean = result.is_ok()
            || (!conn.client.is_closed() && conn.client.batch_execute("ROLLBACK").await.is_ok());
        if clean && !conn.client.is_closed() && conn.expires > Instant::now() {
            let conn = self.conn.take().expect("live connection lease");
            self.pool.put(&mut self.pool.queue.lock().unwrap(), conn);
        }
        Ok(result?)
    }

    pub async fn list(self, category: &str) -> Result<Vec<Product>, Failure> {
        if category.contains('\0') {
            let mut lease = self;
            let conn = lease.conn.take().expect("live connection lease");
            lease.pool.put(&mut lease.pool.queue.lock().unwrap(), conn);
            return Err("PostgreSQL text parameter contains NUL".into());
        }
        self.query(false, LIST, &Text(category), Type::UNKNOWN)
            .await?
            .iter()
            .map(|row| Product::read(row, false))
            .collect()
    }

    pub async fn item(self, id: &str) -> Result<Option<Product>, Failure> {
        let rows = if let Ok(n) = id.parse::<i16>() {
            self.query(true, ITEM, &n, Type::INT2).await?
        } else if let Ok(n) = id.parse::<i32>() {
            self.query(true, ITEM, &n, Type::INT4).await?
        } else if let Ok(n) = id.parse::<i64>() {
            self.query(true, ITEM, &n, Type::INT8).await?
        } else {
            self.query(true, ITEM, &Text(id), Type::NUMERIC).await?
        };
        rows.first().map(|row| Product::read(row, true)).transpose()
    }
}

#[derive(Debug)]
struct Text<'a>(&'a str);
impl ToSql for Text<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Failure> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }
    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::UNKNOWN | Type::TEXT | Type::VARCHAR | Type::NUMERIC
        )
    }
    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }
    tokio_postgres::types::to_sql_checked!();
}

#[derive(Debug)]
struct Price(f64);
impl<'a> FromSql<'a> for Price {
    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC | Type::FLOAT8 | Type::FLOAT4)
    }
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Failure> {
        if *ty == Type::FLOAT8 {
            return Ok(Self(f64::from_sql(ty, raw)?));
        }
        if *ty == Type::FLOAT4 {
            return Ok(Self(f32::from_sql(ty, raw)?.into()));
        }
        // PostgreSQL NUMERIC binary format, base 10,000 limbs. Convert to a
        // decimal string before rounding, as float(Decimal) does in Python.
        let mut words = raw
            .chunks_exact(2)
            .map(|w| i16::from_be_bytes([w[0], w[1]]));
        let n = words.next().ok_or("missing numeric limb count")?;
        let weight = words.next().ok_or("missing numeric weight")?;
        let sign = words.next().ok_or("missing numeric sign")?;
        let _scale = words.next().ok_or("missing numeric scale")?;
        if n < 0 || !matches!(sign, 0 | 0x4000) {
            return Err("non-finite or invalid product price".into());
        }
        let mut s = if sign == 0x4000 {
            "-".to_owned()
        } else {
            String::new()
        };
        s.push('0');
        use std::fmt::Write;
        for _ in 0..n {
            write!(s, "{:04}", words.next().ok_or("missing numeric limb")?)?;
        }
        write!(s, "e{}", 4 * (i32::from(weight) + 1 - i32::from(n)))?;
        Ok(Self(s.parse()?))
    }
}

#[derive(Serialize)]
pub struct Product {
    id: i64,
    name: String,
    price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    category: Option<Option<String>>,
}
impl Product {
    fn read(row: &Row, item: bool) -> Result<Self, Failure> {
        let id = match *row.columns()[0].type_() {
            Type::INT2 => i64::from(row.try_get::<_, i16>(0)?),
            Type::INT4 => i64::from(row.try_get::<_, i32>(0)?),
            _ => row.try_get(0)?,
        };
        let Price(price) = row.try_get(2)?;
        if !price.is_finite() {
            return Err("non-finite price".into());
        }
        Ok(Self {
            id,
            name: row.try_get(1)?,
            price,
            category: if item { Some(row.try_get(3)?) } else { None },
        })
    }
}
