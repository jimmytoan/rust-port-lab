use libpq::{Connection, Format, PQResult, Status};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, Semaphore};

const LIST: &str =
    "SELECT id, name, price FROM products WHERE category = $1 ORDER BY price LIMIT 20";
const ONE: &str = "SELECT id, name, price, category FROM products WHERE id = $1";
const SLEEP: &str = "SELECT pg_sleep(0.05)";

struct Session {
    db: Connection,
    queries: HashMap<(&'static str, u32), (u8, String)>,
    expires: Instant,
}

struct State {
    total: usize,
    growing: bool,
    min_idle: usize,
    idle: VecDeque<Session>,
    waiting: VecDeque<oneshot::Sender<Lease>>,
}

pub struct Pool {
    state: Mutex<State>,
    runtime: tokio::runtime::Handle,
    workers: Semaphore,
    dsn: String,
    pub max: usize,
    pub timeout: Duration,
}

struct Lease {
    pool: Arc<Pool>,
    session: Option<Session>,
}

impl Pool {
    pub fn new(dsn: String, max: usize, timeout: Duration) -> Arc<Self> {
        let pool = Arc::new(Self {
            state: Mutex::new(State {
                total: 1,
                growing: false,
                min_idle: 0,
                idle: VecDeque::new(),
                waiting: VecDeque::new(),
            }),
            runtime: tokio::runtime::Handle::current(),
            workers: Semaphore::new(3),
            dsn,
            max,
            timeout,
        });
        pool.connect(false);
        let p = pool.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(600)).await;
                let mut state = p.state.lock().unwrap();
                let unused = state.min_idle;
                state.min_idle = state.idle.len();
                if state.total > 1 && unused > 0 && state.idle.pop_front().is_some() {
                    state.total -= 1;
                    state.min_idle -= 1;
                }
            }
        });
        pool
    }

    fn connect(self: &Arc<Self>, growth: bool) {
        let p = self.clone();
        self.runtime.spawn(async move {
            let start = Instant::now();
            let mut delay = 1.0;
            loop {
                let dsn = p.dsn.clone();
                let permit = p
                    .workers
                    .acquire()
                    .await
                    .expect("pool workers never closed");
                let result = tokio::task::spawn_blocking(move || {
                    Connection::new(&dsn).map_err(|e| e.to_string())
                })
                .await;
                drop(permit);
                match result {
                    Ok(Ok(db)) => {
                        let expires = Instant::now()
                            + Duration::from_secs_f64(3600.0 * (0.95 + jitter() * 0.05));
                        p.put(Session {
                            db,
                            queries: HashMap::new(),
                            expires,
                        });
                        if growth {
                            let mut state = p.state.lock().unwrap();
                            state.growing = false;
                            if state.waiting.iter().any(|w| !w.is_closed()) {
                                p.grow(&mut state);
                            }
                        }
                        return;
                    }
                    Ok(Err(e)) => crate::log(30, &format!("error connecting in db pool: {e}")),
                    Err(e) => crate::log(40, &format!("db connection task failed: {e}")),
                }
                let remaining = Duration::from_secs(300).saturating_sub(start.elapsed());
                if remaining.is_zero() {
                    let mut state = p.state.lock().unwrap();
                    state.total -= 1;
                    if growth {
                        state.growing = false;
                    }
                    return;
                }
                tokio::time::sleep(
                    remaining.min(Duration::from_secs_f64(delay * (0.9 + jitter() * 0.2))),
                )
                .await;
                delay *= 2.0;
            }
        });
    }

    fn grow(self: &Arc<Self>, state: &mut State) {
        if state.total < self.max && !state.growing {
            state.total += 1;
            state.growing = true;
            self.connect(true);
        }
    }

    fn put(self: &Arc<Self>, session: Session) {
        let mut state = self.state.lock().unwrap();
        let mut lease = Lease {
            pool: self.clone(),
            session: Some(session),
        };
        while let Some(sender) = state.waiting.pop_front() {
            match sender.send(lease) {
                Ok(()) => return,
                Err(returned) => lease = returned,
            }
        }
        if let Some(session) = lease.session.take() {
            state.idle.push_back(session);
        }
    }

    async fn checkout(self: &Arc<Self>) -> Result<Lease, crate::Failure> {
        let receiver = {
            let mut state = self.state.lock().unwrap();
            if let Some(session) = state.idle.pop_front() {
                state.min_idle = state.min_idle.min(state.idle.len());
                return Ok(Lease {
                    pool: self.clone(),
                    session: Some(session),
                });
            }
            let (sender, receiver) = oneshot::channel();
            state.waiting.retain(|w| !w.is_closed());
            state.waiting.push_back(sender);
            self.grow(&mut state);
            receiver
        };
        tokio::time::timeout(self.timeout, receiver)
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or(crate::Failure::Busy)
    }

    pub async fn products(
        self: &Arc<Self>,
        category: String,
        id: Option<String>,
    ) -> crate::Result<Value> {
        let mut lease = self.checkout().await?;
        tokio::task::spawn_blocking(move || {
            let session = lease.session.as_mut().expect("checked-out lease");
            session
                .products(&category, id.as_deref())
                .map_err(crate::Failure::Internal)
        })
        .await
        .map_err(crate::internal)?
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            if session.db.transaction_status() == libpq::transaction::Status::Idle
                && session.expires > Instant::now()
            {
                self.pool.put(session);
            } else {
                self.pool.connect(false);
            }
        }
    }
}

impl Session {
    fn execute(
        &mut self,
        sql: &'static str,
        param: Option<(&str, u32)>,
    ) -> Result<PQResult, String> {
        let mut buf = Vec::new();
        let mut types = Vec::new();
        let mut values = Vec::new();
        if let Some((value, oid)) = param {
            if value.contains('\0') {
                return Err("PostgreSQL text parameter contains NUL".into());
            }
            buf.extend_from_slice(value.as_bytes());
            buf.push(0);
            types.push(oid);
            values.push(Some(buf.as_slice()));
        }
        let key = (sql, param.map_or(0, |(_, oid)| oid));
        let n = self.queries.len();
        let (runs, name) = self
            .queries
            .entry(key)
            .or_insert_with(|| (0, format!("_pg3_{n}")));
        let res = if *runs < 5 {
            self.db.exec_params(sql, &types, &values, &[], Format::Text)
        } else {
            if *runs == 5 {
                checked(self.db.prepare(Some(name), sql, &types))?;
                *runs = 6;
            }
            self.db
                .exec_prepared(Some(name), &values, &[], Format::Text)
        };
        let res = checked(res)?;
        if *runs < 5 {
            *runs += 1;
        }
        Ok(res)
    }

    fn products(&mut self, category: &str, id: Option<&str>) -> Result<Value, String> {
        checked(self.db.exec("BEGIN"))?;
        let result = match id {
            Some(id) => self.execute(SLEEP, None).and_then(|_| {
                let oid = if id.parse::<i16>().is_ok() {
                    21
                } else if id.parse::<i32>().is_ok() {
                    23
                } else if id.parse::<i64>().is_ok() {
                    20
                } else {
                    1700
                };
                self.execute(ONE, Some((id, oid)))
            }),
            None => self.execute(LIST, Some((category, 0))),
        };
        if result.is_err() {
            let _ = self.db.exec("ROLLBACK");
        } else {
            checked(self.db.exec("COMMIT"))?;
        }
        let rows = result?;
        let row = |i| -> Result<Value, String> {
            let text = |col| {
                rows.value(i, col)
                    .map(std::str::from_utf8)
                    .transpose()
                    .map_err(|e| e.to_string())
            };
            let id = text(0)?
                .map(str::parse::<i64>)
                .transpose()
                .map_err(|e| e.to_string())?;
            let price: f64 = text(2)?
                .ok_or("null price")?
                .parse::<f64>()
                .map_err(|e| e.to_string())?;
            if !price.is_finite() {
                return Err("nonfinite price".into());
            }
            let mut out = json!({"id": id, "name": text(1)?, "price": price});
            if rows.nfields() == 4 {
                out["category"] = json!(text(3)?);
            }
            Ok(out)
        };
        if id.is_some() {
            if rows.ntuples() == 0 {
                Ok(Value::Null)
            } else {
                row(0)
            }
        } else {
            (0..rows.ntuples())
                .map(row)
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array)
        }
    }
}

fn checked(result: PQResult) -> Result<PQResult, String> {
    match result.status() {
        Status::CommandOk | Status::TuplesOk => Ok(result),
        _ => Err(result
            .error_message()
            .ok()
            .flatten()
            .unwrap_or_else(|| "PostgreSQL command failed".into())),
    }
}

fn jitter() -> f64 {
    f64::from(uuid::Uuid::new_v4().as_bytes()[0]) / 255.0
}
