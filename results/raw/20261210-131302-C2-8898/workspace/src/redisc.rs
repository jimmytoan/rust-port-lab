//! Minimal RESP client (unbounded pool like redis-py's ConnectionPool; no retries, no timeouts).
use std::sync::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[derive(Debug)]
pub enum RErr {
    /// redis.exceptions.ResponseError
    Response(String),
    /// connection / protocol / decode problems (anything else)
    Other(String),
}

pub enum Reply {
    Nil,
    Int(i64),
    Bulk(Vec<u8>),
    Simple(String),
    Arr(Vec<Reply>),
}

pub struct Redis {
    host: String,
    port: u16,
    db: u32,
    idle: Mutex<Vec<BufReader<TcpStream>>>,
}

impl Redis {
    pub fn from_url(url: &str) -> Redis {
        let rest = url.strip_prefix("redis://").unwrap_or(url);
        let (hostport, path) = match rest.split_once('/') {
            Some((a, b)) => (a, b),
            None => (rest, ""),
        };
        let hostport = hostport.rsplit('@').next().unwrap();
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse().unwrap_or(6379)),
            None => (hostport.to_string(), 6379),
        };
        Redis { host, port, db: path.parse().unwrap_or(0), idle: Mutex::new(Vec::new()) }
    }

    async fn connect(&self) -> Result<BufReader<TcpStream>, RErr> {
        let s = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| RErr::Other(format!("Error connecting to {}:{}. {}.", self.host, self.port, e)))?;
        let _ = s.set_nodelay(true);
        let mut c = BufReader::new(s);
        if self.db != 0 {
            let r = Self::roundtrip(&mut c, &["SELECT", &self.db.to_string()]).await?;
            let _ = r;
        }
        Ok(c)
    }

    fn classify(msg: String) -> RErr {
        let code = msg.split_whitespace().next().unwrap_or("");
        match code {
            "LOADING" | "READONLY" | "MASTERDOWN" | "NOAUTH" | "WRONGPASS" => RErr::Other(msg),
            _ => RErr::Response(msg),
        }
    }

    async fn roundtrip(c: &mut BufReader<TcpStream>, args: &[&str]) -> Result<Reply, RErr> {
        let mut buf = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            buf.extend_from_slice(a.as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        c.get_mut().write_all(&buf).await.map_err(|e| RErr::Other(e.to_string()))?;
        read_reply(c).await
    }

    pub async fn cmd(&self, args: &[&str]) -> Result<Reply, RErr> {
        let pooled = self.idle.lock().unwrap().pop();
        let mut c = match pooled {
            Some(c) => c,
            None => self.connect().await?,
        };
        match Self::roundtrip(&mut c, args).await {
            Ok(r) => {
                self.idle.lock().unwrap().push(c);
                Ok(r)
            }
            Err(RErr::Response(m)) => {
                self.idle.lock().unwrap().push(c);
                Err(RErr::Response(m))
            }
            Err(e) => Err(e),
        }
    }
}

fn read_reply<'a>(
    c: &'a mut BufReader<TcpStream>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Reply, RErr>> + Send + 'a>> {
    Box::pin(async move {
        let mut line = Vec::new();
        let n = c.read_until(b'\n', &mut line).await.map_err(|e| RErr::Other(e.to_string()))?;
        if n == 0 {
            return Err(RErr::Other("Connection closed by server.".into()));
        }
        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        if line.is_empty() {
            return Err(RErr::Other("Protocol error".into()));
        }
        let kind = line[0];
        let rest = String::from_utf8_lossy(&line[1..]).to_string();
        match kind {
            b'+' => Ok(Reply::Simple(rest)),
            b'-' => Err(Redis::classify(rest)),
            b':' => Ok(Reply::Int(rest.parse().map_err(|_| RErr::Other("bad int".into()))?)),
            b'$' => {
                let n: i64 = rest.parse().map_err(|_| RErr::Other("bad len".into()))?;
                if n < 0 {
                    return Ok(Reply::Nil);
                }
                let mut data = vec![0u8; n as usize + 2];
                c.read_exact(&mut data).await.map_err(|e| RErr::Other(e.to_string()))?;
                data.truncate(n as usize);
                Ok(Reply::Bulk(data))
            }
            b'*' => {
                let n: i64 = rest.parse().map_err(|_| RErr::Other("bad len".into()))?;
                if n < 0 {
                    return Ok(Reply::Nil);
                }
                let mut v = Vec::new();
                let mut first_err = None;
                for _ in 0..n {
                    match read_reply(c).await {
                        Ok(r) => v.push(r),
                        Err(RErr::Response(m)) => {
                            first_err.get_or_insert(m);
                        }
                        Err(e) => return Err(e),
                    }
                }
                if let Some(m) = first_err {
                    return Err(RErr::Response(m));
                }
                Ok(Reply::Arr(v))
            }
            _ => Err(RErr::Other("Protocol Error".into())),
        }
    })
}
