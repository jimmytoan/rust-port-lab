//! Python-compatible JSON at the Redis boundary, where the serialized strings
//! (not just the decoded objects) are part of the service's side effects.
use std::{borrow::Cow, fmt::Write};

use serde_json::{Map, Number, Value};

use crate::Failure;

pub fn loads(bytes: &[u8]) -> Result<Value, Failure> {
    // json.loads(bytes) sniffs the UTF encoding, independently of Content-Type.
    let b = bytes;
    let text = if let Some(b) = b.strip_prefix(b"\xef\xbb\xbf") {
        Cow::Borrowed(std::str::from_utf8(b)?)
    } else if let Some(b) = b.strip_prefix(b"\x00\x00\xfe\xff") {
        Cow::Owned(utf32(b, false)?)
    } else if let Some(b) = b.strip_prefix(b"\xff\xfe\x00\x00") {
        Cow::Owned(utf32(b, true)?)
    } else if let Some(b) = b.strip_prefix(b"\xfe\xff") {
        Cow::Owned(utf16(b, false)?)
    } else if let Some(b) = b.strip_prefix(b"\xff\xfe") {
        Cow::Owned(utf16(b, true)?)
    } else if b.starts_with(b"\x00\x00") {
        Cow::Owned(utf32(b, false)?)
    } else if b.len() >= 4 && b[1..4] == [0, 0, 0] {
        Cow::Owned(utf32(b, true)?)
    } else if b.first() == Some(&0) {
        Cow::Owned(utf16(b, false)?)
    } else if b.get(1) == Some(&0) {
        Cow::Owned(utf16(b, true)?)
    } else {
        Cow::Borrowed(std::str::from_utf8(b)?)
    };
    let mut parser = Parser { remaining: &text };
    let value = parser.value(0)?;
    if parser.trimmed().is_empty() {
        Ok(value)
    } else {
        Err(invalid_json())
    }
}

fn utf16(b: &[u8], le: bool) -> Result<String, Failure> {
    if b.len() % 2 != 0 {
        return Err(Failure::internal("truncated UTF-16 input"));
    }
    let units: Vec<_> = b
        .chunks_exact(2)
        .map(|c| {
            let pair = [c[0], c[1]];
            if le {
                u16::from_le_bytes(pair)
            } else {
                u16::from_be_bytes(pair)
            }
        })
        .collect();
    Ok(String::from_utf16(&units)?)
}

fn utf32(b: &[u8], le: bool) -> Result<String, Failure> {
    if b.len() % 4 != 0 {
        return Err(Failure::internal("truncated UTF-32 input"));
    }
    b.chunks_exact(4)
        .map(|c| {
            let raw = [c[0], c[1], c[2], c[3]];
            char::from_u32(if le {
                u32::from_le_bytes(raw)
            } else {
                u32::from_be_bytes(raw)
            })
            .ok_or_else(|| Failure::internal("invalid UTF-32 input"))
        })
        .collect()
}

// Use serde's scalar parser but allow Python's three non-finite literals and a
// larger, bounded nesting depth. Object construction preserves insertion order.
struct Parser<'a> {
    remaining: &'a str,
}

fn invalid_json() -> Failure {
    Failure::internal("invalid JSON")
}

impl<'a> Parser<'a> {
    fn trimmed(&mut self) -> &'a str {
        self.remaining = self.remaining.trim_start_matches([' ', '\t', '\r', '\n']);
        self.remaining
    }

    fn consume(&mut self, c: char) -> bool {
        if let Some(rest) = self.trimmed().strip_prefix(c) {
            self.remaining = rest;
            true
        } else {
            false
        }
    }

    fn string(&mut self) -> Result<String, Failure> {
        let input = self.trimmed();
        if !input.starts_with('"') {
            return Err(invalid_json());
        }
        let mut escaped = false;
        for (i, b) in input.bytes().enumerate().skip(1) {
            if escaped {
                escaped = false;
                continue;
            }
            if b == b'"' {
                self.remaining = &input[i + 1..];
                return Ok(serde_json::from_str(&input[..i + 1])?);
            }
            escaped = b == b'\\';
        }
        Err(invalid_json())
    }

    fn value(&mut self, depth: usize) -> Result<Value, Failure> {
        if depth >= 970 {
            return Err(Failure::internal("JSON nesting limit exceeded"));
        }
        let input = self.trimmed();
        match input.as_bytes().first() {
            Some(b'"') => Ok(Value::String(self.string()?)),
            Some(b'[') => {
                self.remaining = &input[1..];
                let mut values = Vec::new();
                if !self.consume(']') {
                    loop {
                        values.push(self.value(depth + 1)?);
                        if self.consume(']') {
                            break;
                        }
                        if !self.consume(',') {
                            return Err(invalid_json());
                        }
                    }
                }
                Ok(Value::Array(values))
            }
            Some(b'{') => {
                self.remaining = &input[1..];
                let mut values = Map::new();
                if !self.consume('}') {
                    loop {
                        let key = self.string()?;
                        if !self.consume(':') {
                            return Err(invalid_json());
                        }
                        values.insert(key, self.value(depth + 1)?);
                        if self.consume('}') {
                            break;
                        }
                        if !self.consume(',') {
                            return Err(invalid_json());
                        }
                    }
                }
                Ok(Value::Object(values))
            }
            _ => {
                let end = input
                    .find([' ', '\t', '\r', '\n', ',', ']', '}'])
                    .unwrap_or(input.len());
                let token = &input[..end];
                self.remaining = &input[end..];
                match token {
                    "null" => Ok(Value::Null),
                    "true" => Ok(Value::Bool(true)),
                    "false" => Ok(Value::Bool(false)),
                    "NaN" | "Infinity" | "-Infinity" => {
                        Ok(Value::Number(Number::from_string_unchecked(token.into())))
                    }
                    _ if token.starts_with(|c: char| c == '-' || c.is_ascii_digit()) => {
                        if !token.contains(['.', 'e', 'E'])
                            && token.trim_start_matches('-').len() > 4300
                        {
                            return Err(Failure::internal("integer exceeds maximum digit count"));
                        }
                        Ok(Value::Number(serde_json::from_str(token)?))
                    }
                    _ => Err(invalid_json()),
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub enum Format {
    Http,
    Redis,
    Repr,
}

pub fn dumps(value: &Value, format: Format) -> Result<String, Failure> {
    let mut out = String::new();
    render(&mut out, value, format)?;
    Ok(out)
}

fn render(out: &mut String, value: &Value, fmt: Format) -> Result<(), Failure> {
    let repr = matches!(fmt, Format::Repr);
    let sep = if matches!(fmt, Format::Http) {
        (",", ":")
    } else {
        (", ", ": ")
    };
    match value {
        Value::Null => out.push_str(if repr { "None" } else { "null" }),
        Value::Bool(true) => out.push_str(if repr { "True" } else { "true" }),
        Value::Bool(false) => out.push_str(if repr { "False" } else { "false" }),
        Value::String(s) => quote(out, s, fmt),
        Value::Number(n) => {
            let raw = n.as_str();
            if raw.contains(['.', 'e', 'E']) || matches!(raw, "NaN" | "Infinity" | "-Infinity") {
                let f: f64 = raw.parse()?;
                if !f.is_finite() && matches!(fmt, Format::Http) {
                    return Err(Failure::internal(
                        "Out of range float values are not JSON compliant",
                    ));
                }
                format_float(out, f, repr);
            } else {
                out.push_str(if raw == "-0" { "0" } else { raw });
            }
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx != 0 {
                    out.push_str(sep.0);
                }
                render(out, item, fmt)?;
            }
            out.push(']');
        }
        Value::Object(items) => {
            out.push('{');
            for (idx, (key, item)) in items.iter().enumerate() {
                if idx != 0 {
                    out.push_str(sep.0);
                }
                quote(out, key, fmt);
                out.push_str(sep.1);
                render(out, item, fmt)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn quote(out: &mut String, s: &str, fmt: Format) {
    let repr = matches!(fmt, Format::Repr);
    let delim = if repr && (!s.contains('\'') || s.contains('"')) {
        '\''
    } else {
        '"'
    };
    out.push(delim);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            c if c == delim => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' if !repr => out.push_str("\\b"),
            '\x0c' if !repr => out.push_str("\\f"),
            c if repr && (c.is_control() || (c != ' ' && c.is_whitespace())) => {
                let n = c as u32;
                if n <= 0xff {
                    write!(out, "\\x{n:02x}").unwrap();
                } else {
                    write!(out, "\\u{n:04x}").unwrap();
                }
            }
            c if c < ' ' || (matches!(fmt, Format::Redis) && c > '~') => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    write!(out, "\\u{unit:04x}").unwrap();
                }
            }
            c => out.push(c),
        }
    }
    out.push(delim);
}

fn format_float(out: &mut String, f: f64, repr: bool) {
    if f.is_nan() {
        out.push_str(if repr { "nan" } else { "NaN" });
        return;
    }
    if f.is_sign_negative() {
        out.push('-');
    }
    if f.is_infinite() {
        out.push_str(if repr { "inf" } else { "Infinity" });
        return;
    }
    if f == 0.0 {
        out.push_str("0.0");
        return;
    }
    let mut buf = ryu::Buffer::new();
    let s = buf.format_finite(f.abs());
    let (mantissa, exp) = s
        .split_once('e')
        .map_or((s, 0), |(m, e)| (m, e.parse().unwrap()));
    let dot = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_start_matches('0');
    let exp = dot + exp - (digits.len() - significant.len()) as i32 - 1;
    let digits = significant.trim_end_matches('0');
    if !(-4..16).contains(&exp) {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        write!(out, "e{:+03}", exp).unwrap();
    } else if exp < 0 {
        out.push_str("0.");
        for _ in 0..(-exp - 1) {
            out.push('0');
        }
        out.push_str(digits);
    } else {
        let dot = exp as usize + 1;
        if dot < digits.len() {
            out.push_str(&digits[..dot]);
            out.push('.');
            out.push_str(&digits[dot..]);
        } else {
            out.push_str(digits);
            for _ in digits.len()..dot {
                out.push('0');
            }
            out.push_str(".0");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_payload_matches_python_dump() {
        let value = loads(
            r#"{"product_id":-0,"text":"é😀","nums":[1e2,-0.0,1e20,1e-7,9007199254740999]}"#
                .as_bytes(),
        )
        .unwrap();
        assert_eq!(
            dumps(&value, Format::Redis).unwrap(),
            r#"{"product_id": 0, "text": "\u00e9\ud83d\ude00", "nums": [100.0, -0.0, 1e+20, 1e-07, 9007199254740999]}"#
        );
    }

    #[test]
    fn nonfinite_values_are_accepted_for_storage_but_not_for_responses() {
        let value = loads(br#"[NaN, Infinity, -Infinity, 1e1000]"#).unwrap();
        assert_eq!(
            dumps(&value, Format::Redis).unwrap(),
            "[NaN, Infinity, -Infinity, Infinity]"
        );
        assert!(dumps(&value, Format::Http).is_err());
        assert!(loads(b"[-NaN]").is_err());
    }

    #[test]
    fn understands_utf16_payloads_and_preserves_key_order_on_replacement() {
        let body = r#"{"b": 1, "a": 2, "b": 3}"#;
        let bytes: Vec<_> = [0xff, 0xfe]
            .into_iter()
            .chain(body.encode_utf16().flat_map(u16::to_le_bytes))
            .collect();
        assert_eq!(
            dumps(&loads(&bytes).unwrap(), Format::Http).unwrap(),
            r#"{"b":3,"a":2}"#
        );
    }
}
