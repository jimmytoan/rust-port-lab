//! JSON used at the Redis boundary. Python retains arbitrary integers, allows
//! nonfinite numbers on input, and preserves escaped unpaired surrogates.
use indexmap::IndexMap;
use std::fmt::Write;
use unicode_general_category::{GeneralCategory as Cat, get_general_category};

#[derive(Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    String(Vec<u16>),
    Array(Vec<Value>),
    Object(IndexMap<Vec<u16>, Value>),
}

type Result<T> = std::result::Result<T, &'static str>;

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        if let Self::Object(object) = self {
            object.get(&key.encode_utf16().collect::<Vec<_>>())
        } else {
            None
        }
    }
}

pub fn loads(bytes: &[u8]) -> Result<Value> {
    // Python json.loads(bytes) detects UTF-8/16/32, with or without a BOM.
    let source = decode_bytes(bytes)?;
    let mut parser = Parser {
        source: &source,
        pos: 0,
    };
    let value = parser.value(0)?;
    parser.whitespace();
    if parser.pos != parser.source.len() {
        return Err("extra data after JSON value");
    }
    Ok(value)
}

fn decode_bytes(bytes: &[u8]) -> Result<Vec<u16>> {
    let (width, le, bytes) = if let Some(body) = bytes.strip_prefix(b"\xff\xfe\0\0") {
        (4, true, body)
    } else if let Some(body) = bytes.strip_prefix(b"\0\0\xfe\xff") {
        (4, false, body)
    } else if let Some(body) = bytes.strip_prefix(b"\xff\xfe") {
        (2, true, body)
    } else if let Some(body) = bytes.strip_prefix(b"\xfe\xff") {
        (2, false, body)
    } else if let Some(body) = bytes.strip_prefix(b"\xef\xbb\xbf") {
        (1, true, body)
    } else if let [first, second, third, fourth, ..] = bytes {
        if *first == 0 {
            (if *second == 0 { 4 } else { 2 }, false, bytes)
        } else if *second == 0 {
            (if *third == 0 && *fourth == 0 { 4 } else { 2 }, true, bytes)
        } else {
            (1, true, bytes)
        }
    } else if let [first, second] = bytes {
        if *first == 0 {
            (2, false, bytes)
        } else if *second == 0 {
            (2, true, bytes)
        } else {
            (1, true, bytes)
        }
    } else {
        (1, true, bytes)
    };
    if bytes.len() % width != 0 {
        return Err("incomplete Unicode code unit");
    }
    let mut out = Vec::new();
    match width {
        1 => {
            // Fast path for standard UTF-8; surrogatepass also permits ED A0..BF 80..BF.
            let mut rest = bytes;
            loop {
                match std::str::from_utf8(rest) {
                    Ok(s) => {
                        out.extend(s.encode_utf16());
                        break;
                    }
                    Err(e) => {
                        let (good, bad) = rest.split_at(e.valid_up_to());
                        out.extend(
                            std::str::from_utf8(good)
                                .map_err(|_| "invalid UTF-8")?
                                .encode_utf16(),
                        );
                        if let [0xed, a @ 0xa0..=0xbf, b @ 0x80..=0xbf, tail @ ..] = bad {
                            out.push(0xd000 | (u16::from(*a & 63) << 6) | u16::from(*b & 63));
                            rest = tail;
                        } else {
                            return Err("invalid UTF-8");
                        }
                    }
                }
            }
        }
        2 => out.extend(bytes.chunks_exact(2).map(|b| {
            if le {
                u16::from_le_bytes([b[0], b[1]])
            } else {
                u16::from_be_bytes([b[0], b[1]])
            }
        })),
        _ => {
            for b in bytes.chunks_exact(4) {
                let b = [b[0], b[1], b[2], b[3]];
                let code = if le {
                    u32::from_le_bytes(b)
                } else {
                    u32::from_be_bytes(b)
                };
                if code <= 0xffff {
                    out.push(code as u16);
                } else {
                    out.extend_from_slice(
                        char::from_u32(code)
                            .ok_or("invalid UTF-32")?
                            .encode_utf16(&mut [0; 2]),
                    );
                }
            }
        }
    }
    Ok(out)
}

struct Parser<'a> {
    source: &'a [u16],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u16> {
        self.source.get(self.pos).copied()
    }
    fn ascii(&self) -> u8 {
        self.peek()
            .and_then(|c| u8::try_from(c).ok())
            .unwrap_or(255)
    }
    fn take(&mut self, c: u8) -> bool {
        if self.ascii() == c {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn whitespace(&mut self) {
        while matches!(self.ascii(), b' ' | b'\t' | b'\r' | b'\n') {
            self.pos += 1;
        }
    }
    fn literal(&mut self, text: &str, result: Value) -> Result<Value> {
        if self.source[self.pos..]
            .iter()
            .copied()
            .take(text.len())
            .eq(text.encode_utf16())
        {
            self.pos += text.len();
            Ok(result)
        } else {
            Err("invalid JSON literal")
        }
    }
    fn value(&mut self, depth: usize) -> Result<Value> {
        if depth >= 980 {
            return Err("JSON nesting limit exceeded");
        }
        self.whitespace();
        match self.ascii() {
            b'"' => Ok(Value::String(self.string()?)),
            b'n' => self.literal("null", Value::Null),
            b't' => self.literal("true", Value::Bool(true)),
            b'f' => self.literal("false", Value::Bool(false)),
            b'N' => self.literal("NaN", Value::Float(f64::NAN)),
            b'I' => self.literal("Infinity", Value::Float(f64::INFINITY)),
            b'-' if self.source.get(self.pos + 1) == Some(&u16::from(b'I')) => {
                self.literal("-Infinity", Value::Float(f64::NEG_INFINITY))
            }
            b'-' | b'0'..=b'9' => self.number(),
            b'[' => {
                self.pos += 1;
                self.whitespace();
                let mut array = Vec::new();
                if !self.take(b']') {
                    loop {
                        array.push(self.value(depth + 1)?);
                        self.whitespace();
                        if self.take(b']') {
                            break;
                        }
                        if !self.take(b',') {
                            return Err("expected array separator");
                        }
                    }
                }
                Ok(Value::Array(array))
            }
            b'{' => {
                self.pos += 1;
                self.whitespace();
                let mut object = IndexMap::new();
                if !self.take(b'}') {
                    loop {
                        let key = self.string()?;
                        self.whitespace();
                        if !self.take(b':') {
                            return Err("expected colon");
                        }
                        object.insert(key, self.value(depth + 1)?);
                        self.whitespace();
                        if self.take(b'}') {
                            break;
                        }
                        if !self.take(b',') {
                            return Err("expected object separator");
                        }
                        self.whitespace();
                    }
                }
                Ok(Value::Object(object))
            }
            _ => Err("expected JSON value"),
        }
    }
    fn string(&mut self) -> Result<Vec<u16>> {
        if !self.take(b'"') {
            return Err("expected JSON string");
        }
        let mut result = Vec::new();
        while let Some(c) = self.peek() {
            self.pos += 1;
            match c {
                34 => return Ok(result),
                92 => {
                    let value = match self.ascii() {
                        b'"' | b'\\' | b'/' => u16::from(self.ascii()),
                        b'b' => 8,
                        b'f' => 12,
                        b'n' => 10,
                        b'r' => 13,
                        b't' => 9,
                        b'u' => {
                            let mut code = 0;
                            for _ in 0..4 {
                                self.pos += 1;
                                code = (code << 4)
                                    | (self.ascii() as char)
                                        .to_digit(16)
                                        .ok_or("invalid Unicode escape")?
                                        as u16;
                            }
                            code
                        }
                        _ => return Err("invalid JSON escape"),
                    };
                    self.pos += 1;
                    result.push(value);
                }
                0..=31 => return Err("unescaped JSON control character"),
                _ => result.push(c),
            }
        }
        Err("unterminated JSON string")
    }
    fn number(&mut self) -> Result<Value> {
        let start = self.pos;
        let negative = self.take(b'-');
        if !self.take(b'0') {
            self.digits()?;
        }
        let mut float = self.take(b'.');
        if float {
            self.digits()?;
        }
        if self.take(b'e') || self.take(b'E') {
            float = true;
            if !self.take(b'+') {
                self.take(b'-');
            }
            self.digits()?;
        }
        let text = String::from_utf16_lossy(&self.source[start..self.pos]);
        if float {
            Ok(Value::Float(text.parse().map_err(|_| "invalid float")?))
        } else if text.len() - usize::from(negative) > 4300 {
            Err("integer exceeds Python conversion limit")
        } else {
            Ok(Value::Int(if text == "-0" { "0".into() } else { text }))
        }
    }
    fn digits(&mut self) -> Result<()> {
        let start = self.pos;
        while self.ascii().is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == start {
            Err("expected JSON digit")
        } else {
            Ok(())
        }
    }
}

fn float_repr(n: f64) -> String {
    let s = format!("{n:?}");
    if n.is_nan() {
        return "nan".into();
    }
    if let Some((first, exponent)) = s.split_once('e') {
        let exp: i32 = exponent.parse().unwrap_or_default();
        format!("{first}e{exp:+03}")
    } else {
        s
    }
}

fn json_string(out: &mut String, units: &[u16], ascii: bool) -> Result<()> {
    if !ascii {
        let text = String::from_utf16(units).map_err(|_| "unpaired surrogate in response")?;
        out.push_str(&serde_json::to_string(&text).map_err(|_| "JSON encoding error")?);
        return Ok(());
    }
    out.push('"');
    for &c in units {
        match c {
            34 => out.push_str("\\\""),
            92 => out.push_str("\\\\"),
            8 => out.push_str("\\b"),
            12 => out.push_str("\\f"),
            10 => out.push_str("\\n"),
            13 => out.push_str("\\r"),
            9 => out.push_str("\\t"),
            32..=126 => out.push(char::from(c as u8)),
            _ => {
                let _ = write!(out, "\\u{c:04x}");
            }
        }
    }
    out.push('"');
    Ok(())
}

fn quoted_repr(out: &mut String, units: &[u16]) {
    let quote = if units.contains(&39) && !units.contains(&34) {
        '"'
    } else {
        '\''
    };
    out.push(quote);
    for entry in char::decode_utf16(units.iter().copied()) {
        match entry {
            Err(e) => {
                let _ = write!(out, "\\u{:04x}", e.unpaired_surrogate());
            }
            Ok(c) if c == quote || c == '\\' => {
                out.push('\\');
                out.push(c);
            }
            Ok('\t') => out.push_str("\\t"),
            Ok('\n') => out.push_str("\\n"),
            Ok('\r') => out.push_str("\\r"),
            Ok(c)
                if c == ' '
                    || !matches!(
                        get_general_category(c),
                        Cat::Control
                            | Cat::Format
                            | Cat::PrivateUse
                            | Cat::Unassigned
                            | Cat::LineSeparator
                            | Cat::ParagraphSeparator
                            | Cat::SpaceSeparator
                    ) =>
            {
                out.push(c)
            }
            Ok(c) => {
                let n = u32::from(c);
                let _ = if n <= 0xff {
                    write!(out, "\\x{n:02x}")
                } else if n <= 0xffff {
                    write!(out, "\\u{n:04x}")
                } else {
                    write!(out, "\\U{n:08x}")
                };
            }
        }
    }
    out.push(quote);
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Redis,
    Http,
    Repr,
}

fn encode(out: &mut String, value: &Value, mode: Mode) -> Result<()> {
    let (sep, colon) = if mode == Mode::Http {
        (",", ":")
    } else {
        (", ", ": ")
    };
    match value {
        Value::Null => out.push_str(if mode == Mode::Repr { "None" } else { "null" }),
        Value::Bool(b) => out.push_str(match (*b, mode) {
            (true, Mode::Repr) => "True",
            (false, Mode::Repr) => "False",
            (true, _) => "true",
            (false, _) => "false",
        }),
        Value::Int(n) => out.push_str(n),
        Value::Float(n) if mode != Mode::Repr && !n.is_finite() => {
            if mode == Mode::Http {
                return Err("nonfinite float in response");
            }
            out.push_str(if n.is_nan() {
                "NaN"
            } else if n.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            });
        }
        Value::Float(n) => out.push_str(&float_repr(*n)),
        Value::String(s) if mode == Mode::Repr => quoted_repr(out, s),
        Value::String(s) => json_string(out, s, mode == Mode::Redis)?,
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i != 0 {
                    out.push_str(sep);
                }
                encode(out, item, mode)?;
            }
            out.push(']');
        }
        Value::Object(items) => {
            out.push('{');
            for (i, (key, item)) in items.iter().enumerate() {
                if i != 0 {
                    out.push_str(sep);
                }
                if mode == Mode::Repr {
                    quoted_repr(out, key);
                } else {
                    json_string(out, key, mode == Mode::Redis)?;
                }
                out.push_str(colon);
                encode(out, item, mode)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub fn dumps(value: &Value) -> Result<String> {
    encoded(value, Mode::Redis)
}
pub fn http_json(value: &Value) -> Result<String> {
    encoded(value, Mode::Http)
}
fn encoded(value: &Value, mode: Mode) -> Result<String> {
    let mut out = String::new();
    encode(&mut out, value, mode)?;
    Ok(out)
}

pub fn str_value(value: &Value) -> Result<String> {
    if let Value::String(s) = value {
        String::from_utf16(s).map_err(|_| "unpaired surrogate in Redis argument")
    } else {
        encoded(value, Mode::Repr)
    }
}

pub fn order(id: &str, user: &Value, items: &Value) -> Result<String> {
    let mut out = format!("{{\"id\": \"{id}\", \"user_id\": ");
    encode(&mut out, user, Mode::Redis)?;
    out.push_str(", \"items\": ");
    encode(&mut out, items, Mode::Redis)?;
    out.push('}');
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_preserves_python_value_types_and_format() {
        let v = loads(br#"{"product_id":[true,null,"caf\u00e9"],"qty":2,"qty":5,"float":1e-5}"#)
            .unwrap();
        assert_eq!(
            dumps(&v).unwrap(),
            r#"{"product_id": [true, null, "caf\u00e9"], "qty": 5, "float": 1e-05}"#
        );
        assert_eq!(
            str_value(v.get("product_id").unwrap()).unwrap(),
            "[True, None, 'café']"
        );
    }

    #[test]
    fn accepts_manual_json_quirks_without_allowing_invalid_response_json() {
        let v = loads(br#"[NaN,Infinity,-Infinity,"\ud800"]"#).unwrap();
        assert_eq!(
            dumps(&v).unwrap(),
            r#"[NaN, Infinity, -Infinity, "\ud800"]"#
        );
        assert!(http_json(&v).is_err());
        let utf16: Vec<u8> = "\u{feff}{\"product_id\":-0}"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        assert_eq!(
            dumps(&loads(&utf16).unwrap()).unwrap(),
            r#"{"product_id": 0}"#
        );
    }

    #[test]
    fn malformed_bodies_do_not_parse() {
        for b in [
            "",
            "{",
            "{}{}",
            "[1,]",
            "[01]",
            "[1e+]",
            "\"\\uff\"",
            "\"\n\"",
        ] {
            assert!(loads(b.as_bytes()).is_err(), "unexpectedly parsed {b:?}");
        }
    }
}
