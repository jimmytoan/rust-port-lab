use bb8::{ManageConnection, Pool};
use serde_json::{Value, json};
use std::{env, error::Error, time::Duration};
use tokio_postgres::{Client, Config, NoTls, Row, types::Type};

pub struct Manager(Config);
pub type Db = Pool<Manager>;

impl ManageConnection for Manager {
    type Connection = Client;
    type Error = tokio_postgres::Error;

    async fn connect(&self) -> Result<Client, Self::Error> {
        let (client, connection) = self.0.connect(NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }

    async fn is_valid(&self, _: &mut Client) -> Result<(), Self::Error> {
        Ok(())
    }

    fn has_broken(&self, client: &mut Client) -> bool {
        client.is_closed()
    }
}

pub fn create_pool() -> Result<Db, Box<dyn Error>> {
    let max: u32 = env::var("DB_POOL_MAX")
        .unwrap_or_else(|_| "10".into())
        .trim()
        .parse()?;
    let timeout: f64 = env::var("DB_POOL_TIMEOUT")
        .unwrap_or_else(|_| "3".into())
        .trim()
        .parse()?;
    if max == 0 {
        return Err("DB_POOL_MAX must be at least 1".into());
    }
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
        .connect_timeout(Duration::from_secs(2))
        .clone();
    Ok(Pool::builder()
        .max_size(max)
        .min_idle(1)
        // psycopg_pool hands out an idle session without probing it. If the
        // server stopped, the first use fails; only later callers time out.
        .test_on_check_out(false)
        .connection_timeout(Duration::try_from_secs_f64(timeout.max(1e-9))?)
        .idle_timeout(Some(Duration::from_secs(600)))
        .max_lifetime(Some(Duration::from_secs(3600)))
        .build_unchecked(Manager(config)))
}

fn product_row(row: &Row, detail: bool) -> Result<Value, tokio_postgres::Error> {
    let id: i64 = row.try_get(0)?;
    let name: &str = row.try_get(1)?;
    let price: f64 = row.try_get(2)?;
    let mut result = json!({"id":id,"name":name,"price":price});
    if detail {
        result["category"] = json!(row.try_get::<_, &str>(3)?);
    }
    Ok(result)
}

pub async fn products(client: &mut Client, category: &str) -> Result<Value, tokio_postgres::Error> {
    let tx = client.transaction().await?;
    let rows = tx.query_typed(
        "SELECT id, name, price::double precision FROM products WHERE category = $1 ORDER BY products.price LIMIT 20",
        &[(&category, Type::TEXT)],
    ).await?;
    tx.commit().await?;
    rows.iter()
        .map(|row| product_row(row, false))
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

pub async fn product(
    client: &mut Client,
    pid: &str,
) -> Result<Option<Value>, tokio_postgres::Error> {
    let tx = client.transaction().await?;
    tx.batch_execute("SELECT pg_sleep(0.05)").await?;
    let row = if let Ok(id) = pid.parse::<i64>() {
        tx.query_typed_opt(
            "SELECT id, name, price::double precision, category FROM products WHERE id = $1",
            &[(&id, Type::INT8)],
        )
        .await?
    } else {
        tx.query_typed_opt(
            "SELECT id, name, price::double precision, category FROM products WHERE id = $1::text::numeric",
            &[(&pid, Type::TEXT)],
        ).await?
    };
    tx.commit().await?;
    row.as_ref().map(|r| product_row(r, true)).transpose()
}

/// Pydantic accepts whitespace, a sign, underscores between digits, and an
/// optional all-zero fractional suffix. Keep arbitrary-size ids as decimal.
pub fn parse_pid(raw: &str) -> Result<String, (&'static str, &'static str)> {
    const PARSING: (&str, &str) = (
        "int_parsing",
        "Input should be a valid integer, unable to parse string as an integer",
    );
    let s = raw.trim();
    let negative = s.starts_with('-');
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let whole = if let Some((whole, frac)) = s.split_once('.') {
        if frac.is_empty() || !frac.bytes().all(|c| c == b'0') {
            return Err(PARSING);
        }
        whole
    } else {
        s
    };
    if !whole
        .split('_')
        .all(|part| !part.is_empty() && part.bytes().all(|c| c.is_ascii_digit()))
    {
        return Err(PARSING);
    }
    let digits = whole.replace('_', "");
    let digits = digits.trim_start_matches('0');
    if digits.len() > 4300 {
        return Err((
            "int_parsing_size",
            "Unable to parse input string as an integer, exceeded maximum size",
        ));
    }
    if digits.is_empty() {
        Ok("0".into())
    } else {
        Ok(format!("{}{digits}", if negative { "-" } else { "" }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn product_ids_follow_path_coercion() {
        for (raw, parsed) in [
            ("  +042.000 ", "42"),
            ("-1_234", "-1234"),
            ("-0", "0"),
            ("1234567890123456789012345", "1234567890123456789012345"),
        ] {
            assert_eq!(parse_pid(raw), Ok(parsed.into()));
        }
        for bad in ["２", "1.1", "1__2", "1e1", "2.", "-"] {
            assert_eq!(parse_pid(bad).unwrap_err().0, "int_parsing");
        }
        assert_eq!(
            parse_pid(&"9".repeat(4301)).unwrap_err().0,
            "int_parsing_size"
        );
    }
}
