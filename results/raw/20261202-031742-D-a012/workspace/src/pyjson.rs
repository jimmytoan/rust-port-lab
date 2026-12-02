//! JSON at the Redis boundary follows Python's json module, not FastAPI's
//! validation model. In particular input is independent of MIME type, integer
//! precision is retained, and non-finite floats may be stored but not returned.
use serde::{Serialize, Serializer};
use std::{borrow::Cow, fmt::Write};

#[derive(Debug)]
pub enum Value {
    Null,
    Bool(bool),
    String(String),
    Number(String),
    Array(Vec<Value>),
    Object(indexmap::IndexMap<String, Value>),
}

pub fn parse(bytes: &[u8]) -> Result<Value, &'static str> {
    let text = decode(bytes).ok_or("invalid JSON encoding")?;
    let mut parser = Parser {
        input: &text,
        at: 0,
    };
    parser.value(0).and_then(|v| {
        parser.space();
        if parser.at == text.len() {
            Ok(v)
        } else {
            Err("trailing JSON input")
        }
    })
}

fn decode(bytes: &[u8]) -> Option<Cow<'_, str>> {
    // The Python bytes decoder also auto-detects UTF-16/32, with or without BOM.
    let (width, little, skip) = match bytes {
        [0xff, 0xfe, 0, 0, ..] => (4, true, 4),
        [0, 0, 0xfe, 0xff, ..] => (4, false, 4),
        [0xff, 0xfe, ..] => (2, true, 2),
        [0xfe, 0xff, ..] => (2, false, 2),
        [0xef, 0xbb, 0xbf, ..] => (1, false, 3),
        [0, 0, _, _, ..] => (4, false, 0),
        [0, _, ..] => (2, false, 0),
        [_, 0, 0, 0, ..] => (4, true, 0),
        [_, 0, ..] => (2, true, 0),
        _ => (1, false, 0),
    };
    let bytes = &bytes[skip..];
    if !bytes.len().is_multiple_of(width) {
        return None;
    }
    match width {
        1 => Some(Cow::Borrowed(std::str::from_utf8(bytes).ok()?)),
        2 => {
            let units = bytes.chunks_exact(2).map(|s| {
                if little {
                    u16::from_le_bytes([s[0], s[1]])
                } else {
                    u16::from_be_bytes([s[0], s[1]])
                }
            });
            Some(Cow::Owned(
                char::decode_utf16(units)
                    .collect::<Result<String, _>>()
                    .ok()?,
            ))
        }
        _ => {
            let chars = bytes.chunks_exact(4).map(|s| {
                let arr = [s[0], s[1], s[2], s[3]];
                char::from_u32(if little {
                    u32::from_le_bytes(arr)
                } else {
                    u32::from_be_bytes(arr)
                })
            });
            Some(Cow::Owned(chars.collect::<Option<String>>()?))
        }
    }
}

struct Parser<'a> {
    input: &'a str,
    at: usize,
}
impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.at).copied()
    }
    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.at += 1;
        }
    }
    fn take(&mut self, b: u8) -> bool {
        if self.peek() == Some(b) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn string(&mut self) -> Result<String, &'static str> {
        let from = self.at;
        if !self.take(b'"') {
            return Err("expected JSON string");
        }
        while let Some(b) = self.peek() {
            self.at += 1;
            if b == b'"' {
                return serde_json::from_str(&self.input[from..self.at])
                    .map_err(|_| "invalid JSON string");
            }
            if b == b'\\' && self.peek().is_some() {
                self.at += 1;
            }
        }
        Err("unclosed JSON string")
    }
    fn digits(&mut self) {
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.at += 1;
        }
    }
    fn number(&mut self) -> Result<Value, &'static str> {
        let from = self.at;
        self.take(b'-');
        let int = self.at;
        if !self.take(b'0') {
            self.digits();
        }
        if self.at == int {
            return Err("invalid number");
        }
        let mut float = false;
        if self.take(b'.') {
            float = true;
            let start = self.at;
            self.digits();
            if self.at == start {
                return Err("invalid fraction");
            }
        }
        if self.take(b'e') || self.take(b'E') {
            float = true;
            if !self.take(b'+') {
                self.take(b'-');
            }
            let start = self.at;
            self.digits();
            if self.at == start {
                return Err("invalid exponent");
            }
        }
        let s = &self.input[from..self.at];
        let s = if float {
            float_text(s.parse().map_err(|_| "invalid float")?)
        } else if self.at - int > 4300 {
            return Err("integer too long");
        } else if s == "-0" {
            "0".to_owned()
        } else {
            s.to_owned()
        };
        Ok(Value::Number(s))
    }
    fn value(&mut self, depth: usize) -> Result<Value, &'static str> {
        // Bound recursion for hostile nesting; ordinary inputs use the same path.
        if depth >= 995 {
            return Err("JSON nested too deeply");
        }
        self.space();
        match self.peek() {
            Some(b'"') => Ok(Value::String(self.string()?)),
            Some(b'[') => {
                self.at += 1;
                self.space();
                let mut a = Vec::new();
                if !self.take(b']') {
                    loop {
                        a.push(self.value(depth + 1)?);
                        self.space();
                        if self.take(b']') {
                            break;
                        }
                        if !self.take(b',') {
                            return Err("unclosed JSON array");
                        }
                    }
                }
                Ok(Value::Array(a))
            }
            Some(b'{') => {
                self.at += 1;
                self.space();
                let mut obj = indexmap::IndexMap::new();
                if !self.take(b'}') {
                    loop {
                        let key = self.string()?;
                        self.space();
                        if !self.take(b':') {
                            return Err("expected object colon");
                        }
                        obj.insert(key, self.value(depth + 1)?);
                        self.space();
                        if self.take(b'}') {
                            break;
                        }
                        if !self.take(b',') {
                            return Err("unclosed JSON object");
                        }
                        self.space();
                    }
                }
                Ok(Value::Object(obj))
            }
            _ => {
                for (literal, v) in [
                    ("null", Value::Null),
                    ("true", Value::Bool(true)),
                    ("false", Value::Bool(false)),
                ] {
                    if self.input[self.at..].starts_with(literal) {
                        self.at += literal.len();
                        return Ok(v);
                    }
                }
                for literal in ["NaN", "Infinity", "-Infinity"] {
                    if self.input[self.at..].starts_with(literal) {
                        self.at += literal.len();
                        return Ok(Value::Number(literal.to_owned()));
                    }
                }
                self.number()
            }
        }
    }
}

fn float_text(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        }
        .into();
    }
    let s = format!("{f:?}");
    if let Some((digits, power)) = s.split_once('e') {
        if let Ok(power) = power.parse::<i32>() {
            return format!("{digits}e{power:+03}");
        }
    }
    s
}

pub fn serialize_float<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    float_text(*value)
        .parse::<serde_json::Number>()
        .map_err(serde::ser::Error::custom)?
        .serialize(serializer)
}

impl Value {
    pub fn get(&self, key: &str) -> Result<&Self, &'static str> {
        if let Self::Object(o) = self {
            o.get(key).ok_or("missing JSON key")
        } else {
            Err("expected JSON object")
        }
    }

    pub fn dump(&self) -> String {
        let mut out = String::new();
        let _ = self.emit(&mut out, false);
        out
    }

    pub fn compact(&self) -> Result<String, &'static str> {
        let mut out = String::new();
        self.emit(&mut out, true)?;
        Ok(out)
    }

    fn emit(&self, out: &mut String, compact: bool) -> Result<(), &'static str> {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::String(s) => quote(out, s, !compact),
            Self::Number(n) => {
                if compact && matches!(n.as_str(), "NaN" | "Infinity" | "-Infinity") {
                    return Err("non-finite JSON response");
                }
                out.push_str(n);
            }
            Self::Array(a) => {
                out.push('[');
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if compact { "," } else { ", " });
                    }
                    v.emit(out, compact)?;
                }
                out.push(']');
            }
            Self::Object(o) => {
                out.push('{');
                for (i, (k, v)) in o.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if compact { "," } else { ", " });
                    }
                    quote(out, k, !compact);
                    out.push_str(if compact { ":" } else { ": " });
                    v.emit(out, compact)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }

    pub fn python_str(&self) -> String {
        if let Self::String(s) = self {
            return s.clone();
        }
        let mut out = String::new();
        self.repr(&mut out);
        out
    }

    fn repr(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("None"),
            Self::Bool(b) => out.push_str(if *b { "True" } else { "False" }),
            Self::Number(n) => out.push_str(match n.as_str() {
                "NaN" => "nan",
                "Infinity" => "inf",
                "-Infinity" => "-inf",
                s => s,
            }),
            Self::String(s) => repr_string(out, s),
            Self::Array(a) => {
                out.push('[');
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    v.repr(out);
                }
                out.push(']');
            }
            Self::Object(o) => {
                out.push('{');
                for (i, (k, v)) in o.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    repr_string(out, k);
                    out.push_str(": ");
                    v.repr(out);
                }
                out.push('}');
            }
        }
    }
}

fn quote(out: &mut String, s: &str, ascii: bool) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (ascii && !((' '..='~').contains(&c))) => {
                for uc in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(out, "\\u{uc:04x}");
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn repr_string(out: &mut String, s: &str) {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    out.push(quote);
    for c in s.chars() {
        match c {
            c if c == quote || c == '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control()
                || (c.is_whitespace() && c != ' ')
                || matches!(c, '\u{200b}'..='\u{200f}' | '\u{feff}') =>
            {
                let cp = c as u32;
                if cp < 0x100 {
                    let _ = write!(out, "\\x{cp:02x}");
                } else if cp < 0x10000 {
                    let _ = write!(out, "\\u{cp:04x}");
                } else {
                    let _ = write!(out, "\\U{cp:08x}");
                }
            }
            c => out.push(c),
        }
    }
    out.push(quote);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_encoding_preserves_key_order_and_python_whitespace() {
        let input = r#"{"product_id":[null,true,{"q":"a'b","x":1e-7}],"note":"café 😃","qty":1.0,"qty":2.0}"#;
        let value = parse(input.as_bytes()).unwrap();
        assert_eq!(
            value.dump(),
            r#"{"product_id": [null, true, {"q": "a'b", "x": 1e-07}], "note": "caf\u00e9 \ud83d\ude03", "qty": 2.0}"#
        );
        assert_eq!(
            value.get("product_id").unwrap().python_str(),
            r#"[None, True, {'q': "a'b", 'x': 1e-07}]"#
        );
        assert_eq!(
            value.compact().unwrap(),
            r#"{"product_id":[null,true,{"q":"a'b","x":1e-07}],"note":"café 😃","qty":2.0}"#
        );
    }

    #[test]
    fn input_encoding_and_numeric_quirks() {
        let bytes: Vec<_> = "[1e999,-0,NaN,99999999999999999999999999]"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        let value = parse(&bytes).unwrap();
        assert_eq!(
            value.dump(),
            "[Infinity, 0, NaN, 99999999999999999999999999]"
        );
        assert!(value.compact().is_err());
        for malformed in ["", "{", "[1,]", "01", "1.10 trailing", "1e+-2"] {
            assert!(parse(malformed.as_bytes()).is_err(), "{malformed}");
        }
    }
}
