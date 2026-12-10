//! Python-`json`-compatible value, parser and serialisers (only what the service needs).

#[derive(Clone, Debug)]
pub enum Val {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    Str(Vec<u16>),
    List(Vec<Val>),
    Dict(Vec<(Vec<u16>, Val)>),
}

pub fn float_repr(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if f == 0.0 {
        return if f.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let s = format!("{:e}", f.abs());
    let (m, e) = s.split_once('e').unwrap();
    let exp: i32 = e.parse().unwrap();
    let digits: String = m.chars().filter(|c| *c != '.').collect();
    let sign = if f < 0.0 { "-" } else { "" };
    if exp >= 16 || exp < -4 {
        let mut out = String::from(sign);
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
        out
    } else if exp >= 0 {
        let n = exp as usize + 1;
        let mut d = digits.clone();
        while d.len() < n {
            d.push('0');
        }
        let (a, b) = d.split_at(n);
        format!("{}{}.{}", sign, a, if b.is_empty() { "0" } else { b })
    } else {
        format!("{}0.{}{}", sign, "0".repeat((-exp - 1) as usize), digits)
    }
}

fn json_float(f: f64, allow_nan: bool) -> Result<String, ()> {
    if f.is_nan() {
        return if allow_nan { Ok("NaN".into()) } else { Err(()) };
    }
    if f.is_infinite() {
        return if allow_nan {
            Ok(if f > 0.0 { "Infinity".into() } else { "-Infinity".into() })
        } else {
            Err(())
        };
    }
    Ok(float_repr(f))
}

pub fn units_to_string(u: &[u16]) -> Result<String, ()> {
    String::from_utf16(u).map_err(|_| ())
}

pub fn s16(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// json string literal. ascii=true: ensure_ascii; ascii=false: raw (fails on lone surrogates, as UTF-8 encoding would).
pub fn escape(u: &[u16], ascii: bool) -> Result<String, ()> {
    let mut out = String::with_capacity(u.len() + 2);
    out.push('"');
    if ascii {
        for &c in u {
            match c {
                0x22 => out.push_str("\\\""),
                0x5c => out.push_str("\\\\"),
                0x0a => out.push_str("\\n"),
                0x0d => out.push_str("\\r"),
                0x09 => out.push_str("\\t"),
                0x08 => out.push_str("\\b"),
                0x0c => out.push_str("\\f"),
                0x20..=0x7e => out.push(c as u8 as char),
                _ => out.push_str(&format!("\\u{:04x}", c)),
            }
        }
    } else {
        let s = units_to_string(u)?;
        for ch in s.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{8}' => out.push_str("\\b"),
                '\u{c}' => out.push_str("\\f"),
                c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
    }
    out.push('"');
    Ok(out)
}

pub fn esc_str(s: &str) -> String {
    escape(&s16(s), false).unwrap()
}

/// ascii=true: json.dumps default; ascii=false: compact FastAPI JSONResponse rendering (allow_nan=False).
pub fn dumps(v: &Val, ascii: bool) -> Result<String, ()> {
    let mut out = String::new();
    dump_into(v, ascii, &mut out)?;
    Ok(out)
}

fn dump_into(v: &Val, ascii: bool, out: &mut String) -> Result<(), ()> {
    let (isep, ksep) = if ascii { (", ", ": ") } else { (",", ":") };
    match v {
        Val::Null => out.push_str("null"),
        Val::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Val::Int(s) => out.push_str(s),
        Val::Float(f) => out.push_str(&json_float(*f, ascii)?),
        Val::Str(u) => out.push_str(&escape(u, ascii)?),
        Val::List(l) => {
            out.push('[');
            for (i, x) in l.iter().enumerate() {
                if i > 0 {
                    out.push_str(isep);
                }
                dump_into(x, ascii, out)?;
            }
            out.push(']');
        }
        Val::Dict(d) => {
            out.push('{');
            for (i, (k, x)) in d.iter().enumerate() {
                if i > 0 {
                    out.push_str(isep);
                }
                out.push_str(&escape(k, ascii)?);
                out.push_str(ksep);
                dump_into(x, ascii, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn str_repr(u: &[u16]) -> String {
    let has_sq = u.contains(&0x27);
    let has_dq = u.contains(&0x22);
    let q: u16 = if has_sq && !has_dq { 0x22 } else { 0x27 };
    let mut out = String::new();
    out.push(q as u8 as char);
    for r in char::decode_utf16(u.iter().copied()) {
        match r {
            Err(e) => out.push_str(&format!("\\u{:04x}", e.unpaired_surrogate())),
            Ok(c) => {
                let n = c as u32;
                if n == q as u32 || c == '\\' {
                    out.push('\\');
                    out.push(c);
                } else if c == '\n' {
                    out.push_str("\\n");
                } else if c == '\r' {
                    out.push_str("\\r");
                } else if c == '\t' {
                    out.push_str("\\t");
                } else if n < 0x20 || n == 0x7f {
                    out.push_str(&format!("\\x{:02x}", n));
                } else if n < 0x7f {
                    out.push(c);
                } else if c.is_control() || (c.is_whitespace()) {
                    if n <= 0xff {
                        out.push_str(&format!("\\x{:02x}", n));
                    } else if n <= 0xffff {
                        out.push_str(&format!("\\u{:04x}", n));
                    } else {
                        out.push_str(&format!("\\U{:08x}", n));
                    }
                } else {
                    out.push(c);
                }
            }
        }
    }
    out.push(q as u8 as char);
    out
}

pub fn repr(v: &Val) -> String {
    match v {
        Val::Null => "None".into(),
        Val::Bool(b) => (if *b { "True" } else { "False" }).into(),
        Val::Int(s) => s.clone(),
        Val::Float(f) => float_repr(*f),
        Val::Str(u) => str_repr(u),
        Val::List(l) => format!("[{}]", l.iter().map(repr).collect::<Vec<_>>().join(", ")),
        Val::Dict(d) => format!(
            "{{{}}}",
            d.iter().map(|(k, x)| format!("{}: {}", str_repr(k), repr(x))).collect::<Vec<_>>().join(", ")
        ),
    }
}

/// Python `str(v)`; Err when the result would not be encodable (lone surrogate at top level).
pub fn py_str(v: &Val) -> Result<String, ()> {
    match v {
        Val::Str(u) => units_to_string(u),
        _ => Ok(repr(v)),
    }
}

// ---------------------------------------------------------------- parser
const MAX_DEPTH: usize = 900;

struct P<'a> {
    b: &'a [u8],
    i: usize,
}

/// json.loads(bytes) for utf-8 input (BOM tolerated).
pub fn loads(bytes: &[u8]) -> Result<Val, ()> {
    let bytes = bytes.strip_prefix(&[0xef, 0xbb, 0xbf][..]).unwrap_or(bytes);
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    let mut p = P { b: text.as_bytes(), i: 0 };
    p.ws();
    let v = p.value(0)?;
    p.ws();
    if p.i != p.b.len() {
        return Err(());
    }
    Ok(v)
}

impl<'a> P<'a> {
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }
    fn lit(&mut self, s: &str) -> bool {
        if self.b[self.i..].starts_with(s.as_bytes()) {
            self.i += s.len();
            true
        } else {
            false
        }
    }
    fn value(&mut self, depth: usize) -> Result<Val, ()> {
        if depth > MAX_DEPTH {
            return Err(());
        }
        let c = *self.b.get(self.i).ok_or(())?;
        match c {
            b'"' => Ok(Val::Str(self.string()?)),
            b'{' => {
                self.i += 1;
                let mut d: Vec<(Vec<u16>, Val)> = Vec::new();
                self.ws();
                if self.b.get(self.i) == Some(&b'}') {
                    self.i += 1;
                    return Ok(Val::Dict(d));
                }
                loop {
                    self.ws();
                    if self.b.get(self.i) != Some(&b'"') {
                        return Err(());
                    }
                    let k = self.string()?;
                    self.ws();
                    if self.b.get(self.i) != Some(&b':') {
                        return Err(());
                    }
                    self.i += 1;
                    self.ws();
                    let v = self.value(depth + 1)?;
                    if let Some(e) = d.iter_mut().find(|(kk, _)| *kk == k) {
                        e.1 = v;
                    } else {
                        d.push((k, v));
                    }
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {
                            self.i += 1;
                            return Ok(Val::Dict(d));
                        }
                        _ => return Err(()),
                    }
                }
            }
            b'[' => {
                self.i += 1;
                let mut l = Vec::new();
                self.ws();
                if self.b.get(self.i) == Some(&b']') {
                    self.i += 1;
                    return Ok(Val::List(l));
                }
                loop {
                    self.ws();
                    l.push(self.value(depth + 1)?);
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            return Ok(Val::List(l));
                        }
                        _ => return Err(()),
                    }
                }
            }
            b'n' if self.lit("null") => Ok(Val::Null),
            b't' if self.lit("true") => Ok(Val::Bool(true)),
            b'f' if self.lit("false") => Ok(Val::Bool(false)),
            b'N' if self.lit("NaN") => Ok(Val::Float(f64::NAN)),
            b'I' if self.lit("Infinity") => Ok(Val::Float(f64::INFINITY)),
            b'-' if self.b[self.i..].starts_with(b"-Infinity") => {
                self.i += 9;
                Ok(Val::Float(f64::NEG_INFINITY))
            }
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(()),
        }
    }
    fn number(&mut self) -> Result<Val, ()> {
        let s = self.i;
        let b = self.b;
        let mut i = self.i;
        if b.get(i) == Some(&b'-') {
            i += 1;
        }
        match b.get(i) {
            Some(b'0') => i += 1,
            Some(b'1'..=b'9') => {
                while matches!(b.get(i), Some(b'0'..=b'9')) {
                    i += 1;
                }
            }
            _ => return Err(()),
        }
        let int_end = i;
        let mut is_float = false;
        if b.get(i) == Some(&b'.') && matches!(b.get(i + 1), Some(b'0'..=b'9')) {
            i += 1;
            while matches!(b.get(i), Some(b'0'..=b'9')) {
                i += 1;
            }
            is_float = true;
        }
        if matches!(b.get(i), Some(b'e' | b'E')) {
            let mut j = i + 1;
            if matches!(b.get(j), Some(b'+' | b'-')) {
                j += 1;
            }
            if matches!(b.get(j), Some(b'0'..=b'9')) {
                while matches!(b.get(j), Some(b'0'..=b'9')) {
                    j += 1;
                }
                i = j;
                is_float = true;
            }
        }
        self.i = i;
        let t = std::str::from_utf8(&b[s..i]).unwrap();
        if is_float {
            Ok(Val::Float(t.parse::<f64>().map_err(|_| ())?))
        } else {
            let _ = int_end;
            let digits = t.trim_start_matches('-').len();
            if digits > 4300 {
                return Err(());
            }
            Ok(Val::Int(if t == "-0" { "0".into() } else { t.to_string() }))
        }
    }
    fn string(&mut self) -> Result<Vec<u16>, ()> {
        self.i += 1; // opening quote
        let mut out: Vec<u16> = Vec::new();
        loop {
            let c = *self.b.get(self.i).ok_or(())?;
            match c {
                b'"' => {
                    self.i += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.i += 1;
                    let e = *self.b.get(self.i).ok_or(())?;
                    self.i += 1;
                    match e {
                        b'"' => out.push(0x22),
                        b'\\' => out.push(0x5c),
                        b'/' => out.push(0x2f),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(10),
                        b'r' => out.push(13),
                        b't' => out.push(9),
                        b'u' => {
                            let u = self.hex4()?;
                            out.push(u);
                        }
                        _ => return Err(()),
                    }
                }
                0..=0x1f => return Err(()),
                _ => {
                    // copy one UTF-8 char
                    let rest = std::str::from_utf8(&self.b[self.i..]).map_err(|_| ()).or_else(|_| {
                        // input is valid utf-8 overall; slice may start mid-way only if invalid
                        Err(())
                    });
                    let _ = rest;
                    let len = if c < 0x80 { 1 } else if c >= 0xf0 { 4 } else if c >= 0xe0 { 3 } else { 2 };
                    let s = std::str::from_utf8(&self.b[self.i..self.i + len]).map_err(|_| ())?;
                    out.extend(s.encode_utf16());
                    self.i += len;
                }
            }
        }
    }
    fn hex4(&mut self) -> Result<u16, ()> {
        let h = self.b.get(self.i..self.i + 4).ok_or(())?;
        let mut v: u16 = 0;
        for &x in h {
            let d = (x as char).to_digit(16).ok_or(())? as u16;
            v = v * 16 + d;
        }
        self.i += 4;
        Ok(v)
    }
}
