//! The JSON codec used for Redis payloads. Unlike the HTTP JSON renderer,
//! Python's json.loads/dumps retains lone UTF-16 surrogates and nonfinite floats.
use indexmap::IndexMap;

pub type Text = Vec<u16>;
#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    Text(Text),
    List(Vec<Value>),
    Object(IndexMap<Text, Value>),
}

#[derive(Debug, Clone, Copy)]
pub struct Invalid;
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid JSON or Python JSON value")
    }
}

pub fn text(s: &str) -> Text {
    s.encode_utf16().collect()
}

impl Value {
    pub fn field(&self, key: &str) -> Result<&Self, Invalid> {
        match self {
            Self::Object(obj) => obj.get(&text(key)).ok_or(Invalid),
            _ => Err(Invalid),
        }
    }

    pub fn redis_field(&self) -> Result<String, Invalid> {
        match self {
            Self::Text(s) => String::from_utf16(s).map_err(|_| Invalid),
            other => {
                let mut out = String::new();
                other.render(&mut out, Style::Repr)?;
                Ok(out)
            }
        }
    }

    pub fn dumps(&self) -> String {
        let mut out = String::new();
        // The ASCII writer can represent every value in this model.
        self.render(&mut out, Style::Redis)
            .expect("ASCII JSON rendering is infallible");
        out
    }

    pub fn http(&self) -> Result<String, Invalid> {
        let mut out = String::new();
        self.render(&mut out, Style::Http)?;
        Ok(out)
    }

    fn render(&self, out: &mut String, style: Style) -> Result<(), Invalid> {
        let separator = if style == Style::Http { "," } else { ", " };
        match self {
            Self::Null => out.push_str(if style == Style::Repr { "None" } else { "null" }),
            Self::Bool(b) => out.push_str(match (style == Style::Repr, b) {
                (true, true) => "True",
                (true, false) => "False",
                (_, true) => "true",
                _ => "false",
            }),
            Self::Int(n) => out.push_str(n),
            Self::Float(n) if n.is_finite() => out.push_str(&float(*n)),
            Self::Float(n) => {
                if style == Style::Http {
                    return Err(Invalid);
                }
                let py = style == Style::Repr;
                out.push_str(if n.is_nan() {
                    if py { "nan" } else { "NaN" }
                } else if n.is_sign_negative() {
                    if py { "-inf" } else { "-Infinity" }
                } else if py {
                    "inf"
                } else {
                    "Infinity"
                });
            }
            Self::Text(s) => write_text(out, s, style)?,
            Self::List(list) => {
                out.push('[');
                for (i, value) in list.iter().enumerate() {
                    if i != 0 {
                        out.push_str(separator);
                    }
                    value.render(out, style)?;
                }
                out.push(']');
            }
            Self::Object(map) => {
                out.push('{');
                for (i, (key, value)) in map.iter().enumerate() {
                    if i != 0 {
                        out.push_str(separator);
                    }
                    write_text(out, key, style)?;
                    out.push_str(if style == Style::Http { ":" } else { ": " });
                    value.render(out, style)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }
}

pub fn float(n: f64) -> String {
    let raw = format!("{n:?}");
    if let Some((m, e)) = raw.split_once('e') {
        let exp: i32 = e.parse().expect("f64 formatter exponent");
        format!("{m}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs())
    } else {
        raw
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Style {
    Redis,
    Http,
    Repr,
}

fn write_text(out: &mut String, s: &[u16], style: Style) -> Result<(), Invalid> {
    use std::fmt::Write;
    let quote = if style != Style::Repr || (s.contains(&39) && !s.contains(&34)) {
        '"'
    } else {
        '\''
    };
    out.push(quote);
    let mut chars = char::decode_utf16(s.iter().copied());
    for ch in &mut chars {
        let ch = match ch {
            Ok(c) => c,
            Err(e) if style != Style::Http => {
                let _ = write!(out, "\\u{:04x}", e.unpaired_surrogate());
                continue;
            }
            Err(_) => return Err(Invalid),
        };
        match ch {
            '\\' => out.push_str("\\\\"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' if style != Style::Repr => out.push_str("\\b"),
            '\x0c' if style != Style::Repr => out.push_str("\\f"),
            c if style == Style::Redis && (c < ' ' || c > '~') => {
                for u in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(out, "\\u{u:04x}");
                }
            }
            c if style == Style::Http && c < ' ' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c if style == Style::Repr
                && (c.is_control()
                    || (c.is_whitespace() && c != ' ')
                    || matches!(c, '\u{ad}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}')) =>
            {
                let code = c as u32;
                let _ = if code <= 255 {
                    write!(out, "\\x{code:02x}")
                } else if code <= 65535 {
                    write!(out, "\\u{code:04x}")
                } else {
                    write!(out, "\\U{code:08x}")
                };
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    Ok(())
}

// json.loads(bytes) detects UTF-8/16/32, including inputs with no BOM.
pub fn from_bytes(input: &[u8]) -> Result<Value, Invalid> {
    let (width, little, i) = match input {
        [0xff, 0xfe, 0, 0, ..] => (4, true, 4),
        [0, 0, 0xfe, 0xff, ..] => (4, false, 4),
        [0xff, 0xfe, ..] => (2, true, 2),
        [0xfe, 0xff, ..] => (2, false, 2),
        [0xef, 0xbb, 0xbf, ..] => (1, false, 3),
        [0, 0, ..] if input.len() >= 4 => (4, false, 0),
        [0, _, ..] => (2, false, 0),
        [_, 0, 0, 0, ..] => (4, true, 0),
        [_, 0, ..] => (2, true, 0),
        _ => (1, false, 0),
    };
    let input = &input[i..];
    let encoded = match width {
        1 => {
            // Python uses UTF-8 with surrogatepass.
            let mut tail = input;
            let mut encoded = Vec::new();
            loop {
                match std::str::from_utf8(tail) {
                    Ok(s) => {
                        encoded.extend(s.encode_utf16());
                        break;
                    }
                    Err(e) => {
                        let (valid, rest) = tail.split_at(e.valid_up_to());
                        encoded.extend(
                            std::str::from_utf8(valid)
                                .map_err(|_| Invalid)?
                                .encode_utf16(),
                        );
                        let [0xed, b @ 0xa0..=0xbf, c @ 0x80..=0xbf, rem @ ..] = rest else {
                            return Err(Invalid);
                        };
                        encoded.push(0xd000 | ((b & 63) as u16) << 6 | (c & 63) as u16);
                        tail = rem;
                    }
                }
            }
            encoded
        }
        2 => {
            if input.len() % 2 != 0 {
                return Err(Invalid);
            }
            input
                .chunks_exact(2)
                .map(|b| {
                    if little {
                        u16::from_le_bytes([b[0], b[1]])
                    } else {
                        u16::from_be_bytes([b[0], b[1]])
                    }
                })
                .collect()
        }
        4 => {
            if input.len() % 4 != 0 {
                return Err(Invalid);
            }
            let mut encoded = Vec::new();
            for b in input.chunks_exact(4) {
                let [a, b, c, d] = [b[0], b[1], b[2], b[3]];
                let code = if little {
                    u32::from_le_bytes([a, b, c, d])
                } else {
                    u32::from_be_bytes([a, b, c, d])
                };
                if code <= 0xffff {
                    encoded.push(code as u16);
                } else {
                    encoded.extend_from_slice(
                        char::from_u32(code)
                            .ok_or(Invalid)?
                            .encode_utf16(&mut [0; 2]),
                    );
                }
            }
            encoded
        }
        _ => unreachable!(),
    };
    parse_units(&encoded)
}

pub fn from_str(input: &str) -> Result<Value, Invalid> {
    parse_units(&text(input))
}

fn parse_units(units: &[u16]) -> Result<Value, Invalid> {
    let mut p = Parser { tail: units };
    let value = p.value(0)?;
    p.ws();
    if !p.tail.is_empty() {
        return Err(Invalid);
    }
    Ok(value)
}

struct Parser<'a> {
    tail: &'a [u16],
}
impl Parser<'_> {
    fn peek(&self) -> u16 {
        self.tail.first().copied().unwrap_or(u16::MAX)
    }
    fn next(&mut self) -> Result<u16, Invalid> {
        let (unit, rest) = self.tail.split_first().ok_or(Invalid)?;
        self.tail = rest;
        Ok(*unit)
    }
    fn eat(&mut self, b: u8) -> bool {
        if self.peek() == b as u16 {
            self.tail = &self.tail[1..];
            true
        } else {
            false
        }
    }
    fn ws(&mut self) {
        while matches!(self.peek(), 9 | 10 | 13 | 32) {
            self.tail = &self.tail[1..];
        }
    }
    fn literal(&mut self, expected: &[u8], value: Value) -> Result<Value, Invalid> {
        for b in expected {
            if !self.eat(*b) {
                return Err(Invalid);
            }
        }
        Ok(value)
    }
    fn value(&mut self, depth: usize) -> Result<Value, Invalid> {
        if depth >= 960 {
            return Err(Invalid);
        }
        self.ws();
        match self.peek() {
            34 => Ok(Value::Text(self.string()?)),
            110 => self.literal(b"null", Value::Null),
            116 => self.literal(b"true", Value::Bool(true)),
            102 => self.literal(b"false", Value::Bool(false)),
            78 => self.literal(b"NaN", Value::Float(f64::NAN)),
            73 => self.literal(b"Infinity", Value::Float(f64::INFINITY)),
            45 if self.tail.get(1) == Some(&73) => {
                self.literal(b"-Infinity", Value::Float(f64::NEG_INFINITY))
            }
            45 | 48..=57 => self.number(),
            91 => {
                self.next()?;
                let mut entries = Vec::new();
                self.ws();
                if !self.eat(b']') {
                    loop {
                        entries.push(self.value(depth + 1)?);
                        self.ws();
                        if self.eat(b']') {
                            break;
                        }
                        if !self.eat(b',') {
                            return Err(Invalid);
                        }
                    }
                }
                Ok(Value::List(entries))
            }
            123 => {
                self.next()?;
                let mut entries = IndexMap::new();
                self.ws();
                if !self.eat(b'}') {
                    loop {
                        self.ws();
                        let key = self.string()?;
                        self.ws();
                        if !self.eat(b':') {
                            return Err(Invalid);
                        }
                        entries.insert(key, self.value(depth + 1)?);
                        self.ws();
                        if self.eat(b'}') {
                            break;
                        }
                        if !self.eat(b',') {
                            return Err(Invalid);
                        }
                    }
                }
                Ok(Value::Object(entries))
            }
            _ => Err(Invalid),
        }
    }
    fn string(&mut self) -> Result<Text, Invalid> {
        if !self.eat(b'"') {
            return Err(Invalid);
        }
        let mut result = Vec::new();
        loop {
            match self.next()? {
                34 => return Ok(result),
                0..=31 => return Err(Invalid),
                92 => result.push(match self.next()? {
                    c @ (34 | 47 | 92) => c,
                    98 => 8,
                    102 => 12,
                    110 => 10,
                    114 => 13,
                    116 => 9,
                    117 => {
                        let mut code = 0;
                        for _ in 0..4 {
                            code = code * 16
                                + match self.next()? {
                                    c @ 48..=57 => c - 48,
                                    c @ 65..=70 => c - 55,
                                    c @ 97..=102 => c - 87,
                                    _ => return Err(Invalid),
                                };
                        }
                        code
                    }
                    _ => return Err(Invalid),
                }),
                other => result.push(other),
            }
        }
    }
    fn digits(&mut self) -> usize {
        let count = self
            .tail
            .iter()
            .take_while(|x| (48..=57).contains(*x))
            .count();
        self.tail = &self.tail[count..];
        count
    }
    fn number(&mut self) -> Result<Value, Invalid> {
        let source = self.tail;
        let negative = self.eat(b'-');
        let digits = if self.eat(b'0') { 1 } else { self.digits() };
        if digits == 0 {
            return Err(Invalid);
        }
        let decimal = self.eat(b'.');
        if decimal && self.digits() == 0 {
            return Err(Invalid);
        }
        let exp = self.eat(b'e') || self.eat(b'E');
        if exp {
            let _ = self.eat(b'-') || self.eat(b'+');
            if self.digits() == 0 {
                return Err(Invalid);
            }
        }
        let token =
            String::from_utf16(&source[..source.len() - self.tail.len()]).map_err(|_| Invalid)?;
        if decimal || exp {
            Ok(Value::Float(token.parse().map_err(|_| Invalid)?))
        } else if digits > 4300 {
            Err(Invalid)
        } else {
            Ok(Value::Int(if negative && token == "-0" {
                "0".into()
            } else {
                token
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_wire_format_and_python_hash_fields() {
        let value = from_str(
            r#"{"product_id":[null,true,1e-7,"a'b"],"emoji":"\ud83d\ude00","qty":-0,"qty":0.00}"#,
        )
        .unwrap();
        assert_eq!(
            value.field("product_id").unwrap().redis_field().unwrap(),
            r#"[None, True, 1e-07, "a'b"]"#
        );
        assert_eq!(
            value.dumps(),
            r#"{"product_id": [null, true, 1e-07, "a'b"], "emoji": "\ud83d\ude00", "qty": 0.0}"#
        );
        assert_eq!(
            value.http().unwrap(),
            r#"{"product_id":[null,true,1e-07,"a'b"],"emoji":"😀","qty":0.0}"#
        );
    }

    #[test]
    fn redis_allows_values_the_http_renderer_rejects() {
        for json in [r#""\ud800""#, "NaN", "Infinity", "-Infinity"] {
            let value = from_str(json).unwrap();
            assert_eq!(value.dumps(), json);
            assert!(value.http().is_err());
        }
        assert_eq!(from_str("1e500").unwrap().dumps(), "Infinity");
    }

    #[test]
    fn decodes_utf16_and_rejects_malformed_or_deep_json() {
        let utf16: Vec<_> = "\u{feff}{\"x\":42}"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        assert_eq!(from_bytes(&utf16).unwrap().dumps(), r#"{"x": 42}"#);
        for json in ["", "{", "[1,]", "01", "1.", "1e-", "true null"] {
            assert!(from_str(json).is_err(), "accepted {json:?}");
        }
        assert!(from_str(&format!("{}0{}", "[".repeat(1200), "]".repeat(1200))).is_err());
    }
}
