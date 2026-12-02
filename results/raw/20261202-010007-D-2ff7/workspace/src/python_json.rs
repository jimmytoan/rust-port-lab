//! The Redis boundary uses the stdlib Python JSON dialect. In particular it
//! accepts non-finite floats, wide integers and lone escaped surrogates, and
//! writes ensure_ascii JSON. The FastAPI response encoder rejects non-finite
//! floats and lone surrogates instead.
use crate::ApiError;
use indexmap::IndexMap;
use std::{borrow::Cow, fmt::Write};
use unicode_general_category::{GeneralCategory, get_general_category};

#[derive(Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    String(Vec<u32>),
    Array(Vec<Value>),
    Object(IndexMap<Vec<u32>, Value>),
}

pub fn parse(raw: &[u8]) -> Result<Value, ApiError> {
    let text = decode(raw).ok_or_else(|| ApiError::internal("invalid JSON encoding"))?;
    parse_str(&text)
}

pub fn parse_str(text: &str) -> Result<Value, ApiError> {
    let mut p = Parser(text);
    if let Some(value) = p.value(0) {
        if p.whitespace().is_empty() {
            return Ok(value);
        }
    }
    Err(ApiError::internal("invalid JSON"))
}

fn decode(raw: &[u8]) -> Option<Cow<'_, str>> {
    let (width, big, data) = match raw {
        [0, 0, 0xfe, 0xff, tail @ ..] => (4, true, tail),
        [0xff, 0xfe, 0, 0, tail @ ..] => (4, false, tail),
        [0xfe, 0xff, tail @ ..] => (2, true, tail),
        [0xff, 0xfe, tail @ ..] => (2, false, tail),
        [0xef, 0xbb, 0xbf, tail @ ..] => return std::str::from_utf8(tail).ok().map(Cow::Borrowed),
        [0, 0, ..] if raw.len() >= 4 => (4, true, raw),
        [_, 0, 0, 0, ..] => (4, false, raw),
        [0, _, _, _, ..] | [0, _] => (2, true, raw),
        [_, 0, _, _, ..] | [_, 0] => (2, false, raw),
        _ => return std::str::from_utf8(raw).ok().map(Cow::Borrowed),
    };
    if !data.len().is_multiple_of(width) {
        return None;
    }
    if width == 2 {
        return char::decode_utf16(data.chunks_exact(2).map(|c| {
            let pair = [c[0], c[1]];
            if big {
                u16::from_be_bytes(pair)
            } else {
                u16::from_le_bytes(pair)
            }
        }))
        .collect::<Result<String, _>>()
        .ok()
        .map(Cow::Owned);
    }
    data.chunks_exact(4)
        .map(|c| {
            let word = [c[0], c[1], c[2], c[3]];
            char::from_u32(if big {
                u32::from_be_bytes(word)
            } else {
                u32::from_le_bytes(word)
            })
        })
        .collect::<Option<String>>()
        .map(Cow::Owned)
}

struct Parser<'a>(&'a str);
impl<'a> Parser<'a> {
    fn whitespace(&mut self) -> &'a str {
        self.0 = self.0.trim_start_matches([' ', '\r', '\n', '\t']);
        self.0
    }
    fn take(&mut self, prefix: &str) -> bool {
        if let Some(tail) = self.0.strip_prefix(prefix) {
            self.0 = tail;
            true
        } else {
            false
        }
    }
    fn value(&mut self, depth: usize) -> Option<Value> {
        // CPython limits recursive decoding to roughly 1000 nested values.
        if depth >= 980 {
            return None;
        }
        Some(match self.whitespace().as_bytes().first()? {
            b'"' => Value::String(self.string()?),
            b'{' => {
                self.0 = &self.0[1..];
                let mut fields = IndexMap::new();
                self.whitespace();
                if !self.take("}") {
                    loop {
                        self.whitespace();
                        let key = self.string()?;
                        self.whitespace();
                        if !self.take(":") {
                            return None;
                        }
                        fields.insert(key, self.value(depth + 1)?);
                        self.whitespace();
                        if self.take("}") {
                            break;
                        }
                        if !self.take(",") {
                            return None;
                        }
                    }
                }
                Value::Object(fields)
            }
            b'[' => {
                self.0 = &self.0[1..];
                let mut items = Vec::new();
                self.whitespace();
                if !self.take("]") {
                    loop {
                        items.push(self.value(depth + 1)?);
                        self.whitespace();
                        if self.take("]") {
                            break;
                        }
                        if !self.take(",") {
                            return None;
                        }
                    }
                }
                Value::Array(items)
            }
            b'n' if self.take("null") => Value::Null,
            b't' if self.take("true") => Value::Bool(true),
            b'f' if self.take("false") => Value::Bool(false),
            b'N' if self.take("NaN") => Value::Float(f64::NAN),
            b'I' if self.take("Infinity") => Value::Float(f64::INFINITY),
            b'-' if self.take("-Infinity") => Value::Float(f64::NEG_INFINITY),
            b'-' | b'0'..=b'9' => self.number()?,
            _ => return None,
        })
    }
    fn digits(&mut self) -> usize {
        let n = self.0.bytes().take_while(u8::is_ascii_digit).count();
        self.0 = &self.0[n..];
        n
    }
    fn number(&mut self) -> Option<Value> {
        let start = self.0;
        let negative = self.take("-");
        let n = if self.take("0") { 1 } else { self.digits() };
        if n == 0 {
            return None;
        }
        let dot = self.take(".");
        if dot && self.digits() == 0 {
            return None;
        }
        let exponent = self.take("e") || self.take("E");
        if exponent {
            let _ = self.take("+") || self.take("-");
            if self.digits() == 0 {
                return None;
            }
        }
        let s = &start[..start.len() - self.0.len()];
        if dot || exponent {
            Some(Value::Float(s.parse().ok()?))
        } else if n > 4300 {
            None
        } else {
            Some(Value::Int(
                if negative && s == "-0" { "0" } else { s }.into(),
            ))
        }
    }
    fn string(&mut self) -> Option<Vec<u32>> {
        if !self.take("\"") {
            return None;
        }
        let mut out = Vec::new();
        loop {
            let c = self.0.chars().next()?;
            self.0 = &self.0[c.len_utf8()..];
            let code = match c {
                '"' => return Some(out),
                '\\' => {
                    let escape = *self.0.as_bytes().first()?;
                    if !escape.is_ascii() {
                        return None;
                    }
                    self.0 = &self.0[1..];
                    match escape {
                        b'"' | b'\\' | b'/' => escape.into(),
                        b'b' => 8,
                        b'f' => 12,
                        b'n' => 10,
                        b'r' => 13,
                        b't' => 9,
                        b'u' => {
                            let (high, tail) = hex(self.0)?;
                            self.0 = tail;
                            if (0xd800..=0xdbff).contains(&high)
                                && let Some((low, tail)) = tail.strip_prefix("\\u").and_then(hex)
                                && (0xdc00..=0xdfff).contains(&low)
                            {
                                self.0 = tail;
                                0x10000 + ((high - 0xd800) << 10) + low - 0xdc00
                            } else {
                                high
                            }
                        }
                        _ => return None,
                    }
                }
                c if c < ' ' => return None,
                c => c as u32,
            };
            out.push(code);
        }
    }
}
fn hex(text: &str) -> Option<(u32, &str)> {
    let (word, tail) = text.split_at_checked(4)?;
    if !word.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((u32::from_str_radix(word, 16).ok()?, tail))
}

#[derive(Clone, Copy, PartialEq)]
enum Encoding {
    Dump,
    Repr,
    Response,
}
use Encoding::*;

impl Value {
    pub fn field(&self, key: &str) -> Result<&Value, ApiError> {
        let Self::Object(fields) = self else {
            return Err(ApiError::internal("expected JSON object"));
        };
        fields
            .get(&key.chars().map(u32::from).collect::<Vec<_>>())
            .ok_or_else(|| ApiError::internal(format!("missing {key}")))
    }
    pub fn dumps(&self) -> String {
        let mut out = String::new();
        self.encode(&mut out, Dump);
        out
    }
    pub fn str_field(&self) -> Result<String, ApiError> {
        if let Self::String(points) = self {
            return points
                .iter()
                .copied()
                .map(char::from_u32)
                .collect::<Option<String>>()
                .ok_or_else(|| ApiError::internal("invalid UTF-8 Redis field"));
        }
        let mut out = String::new();
        self.encode(&mut out, Repr);
        Ok(out)
    }
    pub fn append_response(&self, out: &mut String) -> Result<(), ApiError> {
        if self.encode(out, Response) {
            Ok(())
        } else {
            Err(ApiError::internal("value cannot be rendered as UTF-8 JSON"))
        }
    }
    fn encode(&self, out: &mut String, mode: Encoding) -> bool {
        let comma = if mode == Response { "," } else { ", " };
        match self {
            Self::Null => out.push_str(if mode == Repr { "None" } else { "null" }),
            Self::Bool(v) => out.push_str(match (mode == Repr, v) {
                (true, true) => "True",
                (true, false) => "False",
                (false, true) => "true",
                (false, false) => "false",
            }),
            Self::Int(s) => out.push_str(s),
            Self::Float(f) => {
                if f.is_finite() {
                    let s = format!("{f:?}");
                    if let Some((mantissa, e)) = s.split_once('e') {
                        let exp = e.parse::<i32>().expect("float exponent");
                        let _ = write!(out, "{mantissa}e{exp:+03}");
                    } else {
                        out.push_str(&s);
                    }
                } else if mode == Response {
                    return false;
                } else if f.is_nan() {
                    out.push_str(if mode == Repr { "nan" } else { "NaN" });
                } else {
                    if f.is_sign_negative() {
                        out.push('-');
                    }
                    out.push_str(if mode == Repr { "inf" } else { "Infinity" });
                }
            }
            Self::String(s) => return encode_string(s, out, mode),
            Self::Array(items) => {
                out.push('[');
                for (i, x) in items.iter().enumerate() {
                    if i != 0 {
                        out.push_str(comma);
                    }
                    if !x.encode(out, mode) {
                        return false;
                    }
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (i, (k, x)) in fields.iter().enumerate() {
                    if i != 0 {
                        out.push_str(comma);
                    }
                    if !encode_string(k, out, mode) {
                        return false;
                    }
                    out.push_str(if mode == Response { ":" } else { ": " });
                    if !x.encode(out, mode) {
                        return false;
                    }
                }
                out.push('}');
            }
        }
        true
    }
}

fn encode_string(s: &[u32], out: &mut String, mode: Encoding) -> bool {
    let quote = if mode == Repr && (!s.contains(&39) || s.contains(&34)) {
        '\''
    } else {
        '"'
    };
    out.push(quote);
    for &code in s {
        let Some(c) = char::from_u32(code) else {
            if mode == Response {
                return false;
            }
            let _ = write!(out, "\\u{code:04x}");
            continue;
        };
        match c {
            c if c == quote || c == '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x08' if mode != Repr => out.push_str("\\b"),
            '\x0c' if mode != Repr => out.push_str("\\f"),
            c if mode == Repr && !is_printable(c) => {
                let _ = if code <= 255 {
                    write!(out, "\\x{code:02x}")
                } else if code <= 65535 {
                    write!(out, "\\u{code:04x}")
                } else {
                    write!(out, "\\U{code:08x}")
                };
            }
            c if mode != Repr && (c < ' ' || (mode == Dump && c >= '\x7f')) => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    true
}
fn is_printable(c: char) -> bool {
    use GeneralCategory::*;
    c == ' '
        || !matches!(
            get_general_category(c),
            Control
                | Format
                | Surrogate
                | PrivateUse
                | Unassigned
                | LineSeparator
                | ParagraphSeparator
                | SpaceSeparator
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_wire_format_and_field_stringification() {
        let body = parse(br#"{"product_id":[true,null,{"x":"don't","y":"\u00a0"}],"u":"\ud83d\ude00","qty":1e1,"qty":-0.0}"#).unwrap();
        assert_eq!(
            body.field("product_id").unwrap().str_field().unwrap(),
            r#"[True, None, {'x': "don't", 'y': '\xa0'}]"#
        );
        assert_eq!(
            body.dumps(),
            r#"{"product_id": [true, null, {"x": "don't", "y": "\u00a0"}], "u": "\ud83d\ude00", "qty": -0.0}"#
        );
    }

    #[test]
    fn permissive_input_strict_output() {
        let body =
            parse(br#"{"product_id":Infinity,"escaped":"\ud800","value":NaN,"overflow":1e999}"#)
                .unwrap();
        assert_eq!(
            body.dumps(),
            r#"{"product_id": Infinity, "escaped": "\ud800", "value": NaN, "overflow": Infinity}"#
        );
        assert_eq!(
            body.field("product_id").unwrap().str_field().unwrap(),
            "inf"
        );
        assert!(body.append_response(&mut String::new()).is_err());
        assert!(body.field("escaped").unwrap().str_field().is_err());
    }

    #[test]
    fn non_objects_and_encoded_requests() {
        for bad in ["", "{", "[1,]", "{NaN:1}", "[01]", "--1"] {
            assert!(parse(bad.as_bytes()).is_err(), "{bad}");
        }
        for not_object in ["true", "[]", "123", "null", "\"a\""] {
            assert!(
                parse(not_object.as_bytes())
                    .unwrap()
                    .field("product_id")
                    .is_err()
            );
        }
        let utf16: Vec<u8> = "{\"product_id\":42}"
            .encode_utf16()
            .flat_map(u16::to_be_bytes)
            .collect();
        assert_eq!(parse(&utf16).unwrap().dumps(), r#"{"product_id": 42}"#);
    }
}
