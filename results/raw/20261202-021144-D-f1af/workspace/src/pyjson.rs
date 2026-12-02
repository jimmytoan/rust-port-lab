//! The Redis wire values use Python's json.dumps defaults, not the HTTP JSON
//! encoder's defaults. Keep those formats separate, including Python's lax
//! input handling, arbitrary-size integers and non-finite float constants.
use indexmap::IndexMap;
use std::{borrow::Cow, fmt::Write};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Text {
    text: String,
    // The JSON decoder permits lone UTF-16 surrogates. Keep them outside the
    // Rust String (which itself always contains valid UTF-8).
    lone: Vec<(usize, u16)>,
}
impl From<String> for Text {
    fn from(text: String) -> Self {
        Self { text, lone: vec![] }
    }
}
impl From<&str> for Text {
    fn from(text: &str) -> Self {
        text.to_owned().into()
    }
}

#[derive(Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    String(Text),
    Array(Vec<Value>),
    Object(IndexMap<Text, Value>),
}

pub fn parse(bytes: &[u8]) -> Result<Value, &'static str> {
    let source = decode(bytes).ok_or("invalid JSON encoding")?;
    parse_text(&source)
}

pub fn parse_text(source: &str) -> Result<Value, &'static str> {
    let mut parser = Parser(source);
    let value = parser.value(0).ok_or("invalid JSON")?;
    if !parser.trim().is_empty() {
        return Err("trailing JSON data");
    }
    Ok(value)
}

fn decode(b: &[u8]) -> Option<Cow<'_, str>> {
    let (skip, width, le) = match b {
        [0, 0, 0xfe, 0xff, ..] => (4, 4, false),
        [0xff, 0xfe, 0, 0, ..] => (4, 4, true),
        [0xfe, 0xff, ..] => (2, 2, false),
        [0xff, 0xfe, ..] => (2, 2, true),
        [0xef, 0xbb, 0xbf, ..] => (3, 1, false),
        [0, 0, ..] => (0, 4, false),
        [_, 0, 0, 0, ..] => (0, 4, true),
        [0, _, ..] => (0, 2, false),
        [_, 0, ..] => (0, 2, true),
        _ => (0, 1, false),
    };
    let b = &b[skip..];
    if width == 1 {
        return Some(Cow::Borrowed(std::str::from_utf8(b).ok()?));
    }
    if b.len() % width != 0 {
        return None;
    }
    let out = if width == 2 {
        char::decode_utf16(b.chunks_exact(2).map(|c| {
            if le {
                u16::from_le_bytes([c[0], c[1]])
            } else {
                u16::from_be_bytes([c[0], c[1]])
            }
        }))
        .collect::<Result<String, _>>()
        .ok()?
    } else {
        b.chunks_exact(4)
            .map(|c| {
                let a = [c[0], c[1], c[2], c[3]];
                char::from_u32(if le {
                    u32::from_le_bytes(a)
                } else {
                    u32::from_be_bytes(a)
                })
            })
            .collect::<Option<String>>()?
    };
    Some(Cow::Owned(out))
}

struct Parser<'a>(&'a str);
impl<'a> Parser<'a> {
    fn trim(&mut self) -> &'a str {
        self.0 = self.0.trim_start_matches([' ', '\r', '\n', '\t']);
        self.0
    }
    fn take(&mut self, s: &str) -> Option<()> {
        self.0 = self.0.strip_prefix(s)?;
        Some(())
    }
    fn value(&mut self, depth: usize) -> Option<Value> {
        if depth >= 990 {
            return None;
        }
        Some(match self.trim().as_bytes().first()? {
            b'n' => {
                self.take("null")?;
                Value::Null
            }
            b't' => {
                self.take("true")?;
                Value::Bool(true)
            }
            b'f' => {
                self.take("false")?;
                Value::Bool(false)
            }
            b'N' => {
                self.take("NaN")?;
                Value::Float(f64::NAN)
            }
            b'I' => {
                self.take("Infinity")?;
                Value::Float(f64::INFINITY)
            }
            b'-' if self.0.starts_with("-Infinity") => {
                self.take("-Infinity")?;
                Value::Float(f64::NEG_INFINITY)
            }
            b'"' => Value::String(self.string()?),
            b'[' => {
                self.take("[")?;
                let mut a = Vec::new();
                self.trim();
                if self.take("]").is_none() {
                    loop {
                        a.push(self.value(depth + 1)?);
                        self.trim();
                        if self.take("]").is_some() {
                            break;
                        }
                        self.take(",")?;
                    }
                }
                Value::Array(a)
            }
            b'{' => {
                self.take("{")?;
                let mut obj = IndexMap::new();
                self.trim();
                if self.take("}").is_none() {
                    loop {
                        self.trim();
                        let key = self.string()?;
                        self.trim();
                        self.take(":")?;
                        obj.insert(key, self.value(depth + 1)?);
                        self.trim();
                        if self.take("}").is_some() {
                            break;
                        }
                        self.take(",")?;
                    }
                }
                Value::Object(obj)
            }
            b'0'..=b'9' | b'-' => self.number()?,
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
        let negative = self.take("-").is_some();
        let n = if self.take("0").is_some() {
            1
        } else {
            self.digits()
        };
        if n == 0 {
            return None;
        }
        let mut float = false;
        if self.take(".").is_some() {
            float = true;
            if self.digits() == 0 {
                return None;
            }
        }
        if self.take("e").is_some() || self.take("E").is_some() {
            float = true;
            if self.take("+").is_none() {
                self.take("-");
            }
            if self.digits() == 0 {
                return None;
            }
        }
        let token = &start[..start.len() - self.0.len()];
        if float {
            Some(Value::Float(token.parse().ok()?))
        } else if n > 4300 {
            None
        } else {
            Some(Value::Int(
                if negative && token == "-0" {
                    "0"
                } else {
                    token
                }
                .to_owned(),
            ))
        }
    }
    fn hex(&mut self) -> Option<u16> {
        let s = self.0.get(..4)?;
        if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        self.0 = &self.0[4..];
        u16::from_str_radix(s, 16).ok()
    }
    fn string(&mut self) -> Option<Text> {
        self.take("\"")?;
        let mut out = Text::from(String::new());
        loop {
            let n = self
                .0
                .bytes()
                .position(|b| b == b'"' || b == b'\\' || b < 32)?;
            out.text.push_str(&self.0[..n]);
            self.0 = &self.0[n..];
            if self.take("\"").is_some() {
                return Some(out);
            }
            self.take("\\")?;
            let escape = *self.0.as_bytes().first()?;
            if !escape.is_ascii() {
                return None;
            }
            self.0 = &self.0[1..];
            let c = match escape {
                b'"' | b'\\' | b'/' => escape as char,
                b'b' => '\x08',
                b'f' => '\x0c',
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'u' => {
                    let u = self.hex()?;
                    if let Some(c) = char::from_u32(u as u32) {
                        c
                    } else {
                        if (0xd800..=0xdbff).contains(&u) {
                            let mut look = Parser(self.0);
                            if let Some(l) = look
                                .take("\\u")
                                .and_then(|_| look.hex())
                                .filter(|l| (0xdc00..=0xdfff).contains(l))
                            {
                                self.0 = look.0;
                                out.text.push(char::from_u32(
                                    0x10000 + ((u as u32 - 0xd800) << 10) + l as u32 - 0xdc00,
                                )?);
                                continue;
                            }
                        }
                        out.lone.push((out.text.len(), u));
                        continue;
                    }
                }
                _ => return None,
            };
            out.text.push(c);
        }
    }
}

fn float_string(f: f64) -> String {
    let s = format!("{f:?}");
    if let Some((m, e)) = s.split_once('e') {
        if let Ok(e) = e.parse::<i32>() {
            return format!("{m}e{e:+03}");
        }
    }
    s
}

impl Value {
    pub fn remove(&mut self, k: &str) -> Result<Value, &'static str> {
        match self {
            Self::Object(obj) => obj.shift_remove(&Text::from(k)).ok_or("missing JSON field"),
            _ => Err("expected JSON object"),
        }
    }
    pub fn dumps(&self, redis: bool) -> Result<String, &'static str> {
        let mut out = String::new();
        self.write_json(&mut out, redis)?;
        Ok(out)
    }
    fn write_json(&self, out: &mut String, redis: bool) -> Result<(), &'static str> {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Int(n) => out.push_str(n),
            Self::Float(f) if f.is_finite() => out.push_str(&float_string(*f)),
            Self::Float(f) if redis => out.push_str(if f.is_nan() {
                "NaN"
            } else if f.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            }),
            Self::Float(_) => return Err("non-finite HTTP JSON value"),
            Self::String(text) => text.write_json(out, redis)?,
            Self::Array(values) => {
                out.push('[');
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if redis { ", " } else { "," });
                    }
                    v.write_json(out, redis)?;
                }
                out.push(']');
            }
            Self::Object(values) => {
                out.push('{');
                for (i, (key, v)) in values.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if redis { ", " } else { "," });
                    }
                    key.write_json(out, redis)?;
                    out.push_str(if redis { ": " } else { ":" });
                    v.write_json(out, redis)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }
    pub fn field_name(&self) -> Result<String, &'static str> {
        if let Self::String(t) = self {
            return if t.lone.is_empty() {
                Ok(t.text.clone())
            } else {
                Err("unencodable Redis field")
            };
        }
        let mut out = String::new();
        self.repr(&mut out);
        Ok(out)
    }
    fn repr(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("None"),
            Self::Bool(b) => out.push_str(if *b { "True" } else { "False" }),
            Self::Int(n) => out.push_str(n),
            Self::Float(f) => out.push_str(
                if f.is_nan() {
                    "nan".into()
                } else {
                    float_string(*f)
                }
                .as_str(),
            ),
            Self::String(t) => t.repr(out),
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
                    k.repr(out);
                    out.push_str(": ");
                    v.repr(out);
                }
                out.push('}');
            }
        }
    }
}

impl Text {
    fn codepoints(&self, mut emit: impl FnMut(u32)) {
        let mut pos = 0;
        for &(end, lone) in &self.lone {
            for c in self.text[pos..end].chars() {
                emit(c as u32);
            }
            emit(u32::from(lone));
            pos = end;
        }
        for c in self.text[pos..].chars() {
            emit(c as u32);
        }
    }
    fn write_json(&self, out: &mut String, ascii: bool) -> Result<(), &'static str> {
        if !ascii && !self.lone.is_empty() {
            return Err("unencodable HTTP JSON string");
        }
        if self.lone.is_empty()
            && self
                .text
                .bytes()
                .all(|c| c >= 32 && c != b'"' && c != b'\\' && (!ascii || c < 127))
        {
            out.push('"');
            out.push_str(&self.text);
            out.push('"');
            return Ok(());
        }
        out.push('"');
        self.codepoints(|u| match u {
            34 => out.push_str("\\\""),
            92 => out.push_str("\\\\"),
            8 => out.push_str("\\b"),
            9 => out.push_str("\\t"),
            10 => out.push_str("\\n"),
            12 => out.push_str("\\f"),
            13 => out.push_str("\\r"),
            0..=31 => {
                let _ = write!(out, "\\u{u:04x}");
            }
            u if ascii && u >= 127 => {
                if u <= 0xffff {
                    let _ = write!(out, "\\u{u:04x}");
                } else {
                    let _ = write!(
                        out,
                        "\\u{:04x}\\u{:04x}",
                        0xd800 + ((u - 0x10000) >> 10),
                        0xdc00 + ((u - 0x10000) & 1023)
                    );
                }
            }
            u => {
                if let Some(c) = char::from_u32(u) {
                    out.push(c);
                }
            }
        });
        out.push('"');
        Ok(())
    }
    fn repr(&self, out: &mut String) {
        let quote = if self.text.contains('\'') && !self.text.contains('"') {
            '"'
        } else {
            '\''
        };
        out.push(quote);
        self.codepoints(|u| match char::from_u32(u) {
            Some(c) if c == quote || c == '\\' => { out.push('\\'); out.push(c); }
            Some('\n') => out.push_str("\\n"), Some('\r') => out.push_str("\\r"), Some('\t') => out.push_str("\\t"),
            Some(c) if (c.is_control() || (c.is_whitespace() && c != ' ')) && u <= 255 => { let _ = write!(out, "\\x{u:02x}"); }
            Some(c) if !c.is_control() && (!c.is_whitespace() || c == ' ') && !matches!(u, 0xad | 0x200b..=0x200f | 0x202a..=0x202e | 0x2060..=0x206f | 0xfeff | 0xe000..=0xf8ff) => out.push(c),
            _ if u <= 0xffff => { let _ = write!(out, "\\u{u:04x}"); }
            _ => { let _ = write!(out, "\\U{u:08x}"); }
        });
        out.push(quote);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_format_preserves_python_types_and_order() {
        let mut data = parse(br#"{"product_id":[null,true,1.0,"\u00e9"],"large":123456789012345678901234567890,"float":1e-6,"last":"\ud83d\ude42","large":-0}"#).unwrap();
        assert_eq!(
            data.dumps(true).unwrap(),
            r#"{"product_id": [null, true, 1.0, "\u00e9"], "large": 0, "float": 1e-06, "last": "\ud83d\ude42"}"#
        );
        assert_eq!(
            data.remove("product_id").unwrap().field_name().unwrap(),
            "[None, True, 1.0, 'é']"
        );
        assert_eq!(
            parse(b"123456789012345678901234567890")
                .unwrap()
                .dumps(true)
                .unwrap(),
            "123456789012345678901234567890"
        );
    }

    #[test]
    fn redis_and_http_encoders_have_different_error_paths() {
        let data = parse(br#"["\ud800",NaN,Infinity,-Infinity]"#).unwrap();
        assert_eq!(
            data.dumps(true).unwrap(),
            r#"["\ud800", NaN, Infinity, -Infinity]"#
        );
        assert!(data.dumps(false).is_err());
        assert!(parse_text("\u{feff}{}").is_err());
        assert!(parse(b"\xef\xbb\xbf{}").is_ok());
        assert_eq!(
            parse(b"\xff\xfe{\0}\0").unwrap().dumps(false).unwrap(),
            "{}"
        );
    }
}
