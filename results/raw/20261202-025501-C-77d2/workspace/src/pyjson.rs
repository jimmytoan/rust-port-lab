//! The Redis payload format is Python's json.dumps, not the HTTP JSON format.
//! Keep insertion order, arbitrary-size ints, and Python's permissive constants.
use indexmap::IndexMap;
use std::{char::decode_utf16, fmt::Write};
use unicode_general_category::{get_general_category, GeneralCategory::*};

type Text = Vec<u16>;
#[derive(Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    String(Text),
    List(Vec<Value>),
    Object(IndexMap<Text, Value>),
}

impl Value {
    pub fn string(s: &str) -> Self {
        Self::String(s.encode_utf16().collect())
    }
    pub fn take(&mut self, key: &str) -> Option<Value> {
        if let Self::Object(fields) = self {
            fields.shift_remove(&key.encode_utf16().collect::<Text>())
        } else {
            None
        }
    }
    pub fn get(&self, key: &str) -> Option<&Value> {
        if let Self::Object(fields) = self {
            fields.get(&key.encode_utf16().collect::<Text>())
        } else {
            None
        }
    }
    pub fn dump(&self, ascii: bool) -> Result<String, &'static str> {
        let mut out = String::new();
        self.write_json(&mut out, ascii)?;
        Ok(out)
    }
    fn write_json(&self, out: &mut String, ascii: bool) -> Result<(), &'static str> {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Int(s) => out.push_str(s),
            Self::Float(f) => {
                if f.is_finite() {
                    out.push_str(&float(*f));
                } else if !ascii {
                    return Err("nonfinite JSON value");
                } else if f.is_nan() {
                    out.push_str("NaN");
                } else {
                    out.push_str(if f.is_sign_negative() {
                        "-Infinity"
                    } else {
                        "Infinity"
                    });
                }
            }
            Self::String(s) => quote(out, s, ascii)?,
            Self::List(items) => {
                out.push('[');
                for (i, v) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if ascii { ", " } else { "," });
                    }
                    v.write_json(out, ascii)?;
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (i, (k, v)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push_str(if ascii { ", " } else { "," });
                    }
                    quote(out, k, ascii)?;
                    out.push_str(if ascii { ": " } else { ":" });
                    v.write_json(out, ascii)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }
    pub fn str_value(&self) -> Result<String, &'static str> {
        if let Self::String(s) = self {
            return String::from_utf16(s).map_err(|_| "invalid Unicode in Redis field");
        }
        let mut out = String::new();
        self.repr(&mut out);
        Ok(out)
    }
    fn repr(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("None"),
            Self::Bool(b) => out.push_str(if *b { "True" } else { "False" }),
            Self::Int(s) => out.push_str(s),
            Self::Float(f) => out.push_str(&float(*f)),
            Self::String(s) => repr_string(out, s),
            Self::List(items) => {
                out.push('[');
                for (i, v) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    v.repr(out);
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (i, (k, v)) in fields.iter().enumerate() {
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

pub fn float(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    let s = format!("{f:?}");
    if let Some((decimal, exp)) = s.split_once('e') {
        let exp: i32 = exp.parse().expect("formatted exponent");
        format!("{decimal}e{exp:+03}")
    } else {
        s
    }
}

fn quote(out: &mut String, text: &[u16], ascii: bool) -> Result<(), &'static str> {
    out.push('"');
    for c in decode_utf16(text.iter().copied()) {
        match c {
            Ok('"') => out.push_str("\\\""),
            Ok('\\') => out.push_str("\\\\"),
            Ok('\n') => out.push_str("\\n"),
            Ok('\r') => out.push_str("\\r"),
            Ok('\t') => out.push_str("\\t"),
            Ok('\x08') => out.push_str("\\b"),
            Ok('\x0c') => out.push_str("\\f"),
            Ok(c) if c < ' ' || (ascii && c >= '\x7f') => {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
            Ok(c) => out.push(c),
            Err(e) if ascii => {
                let _ = write!(out, "\\u{:04x}", e.unpaired_surrogate());
            }
            Err(_) => return Err("invalid Unicode in HTTP JSON"),
        }
    }
    out.push('"');
    Ok(())
}

fn repr_string(out: &mut String, text: &[u16]) {
    let quote = if text.contains(&39) && !text.contains(&34) {
        '"'
    } else {
        '\''
    };
    out.push(quote);
    for c in decode_utf16(text.iter().copied()) {
        match c {
            Ok(c) if c == quote || c == '\\' => {
                out.push('\\');
                out.push(c);
            }
            Ok('\n') => out.push_str("\\n"),
            Ok('\r') => out.push_str("\\r"),
            Ok('\t') => out.push_str("\\t"),
            Ok(c)
                if c != ' '
                    && matches!(
                        get_general_category(c),
                        Control
                            | Format
                            | Unassigned
                            | PrivateUse
                            | SpaceSeparator
                            | LineSeparator
                            | ParagraphSeparator
                    ) =>
            {
                let n = c as u32;
                let _ = if n < 256 {
                    write!(out, "\\x{n:02x}")
                } else if n < 65536 {
                    write!(out, "\\u{n:04x}")
                } else {
                    write!(out, "\\U{n:08x}")
                };
            }
            Ok(c) => out.push(c),
            Err(e) => {
                let _ = write!(out, "\\u{:04x}", e.unpaired_surrogate());
            }
        }
    }
    out.push(quote);
}

pub fn parse_bytes(bytes: &[u8]) -> Result<Value, &'static str> {
    let b = bytes;
    let input = match b {
        [0xff, 0xfe, 0, 0, ..] => decode32(&b[4..], true)?,
        [0, 0, 0xfe, 0xff, ..] => decode32(&b[4..], false)?,
        [0xff, 0xfe, ..] => decode16(&b[2..], true)?,
        [0xfe, 0xff, ..] => decode16(&b[2..], false)?,
        [0, 0, _, _, ..] => decode32(b, false)?,
        [_, 0, 0, 0, ..] => decode32(b, true)?,
        [0, _, ..] => decode16(b, false)?,
        [_, 0, ..] => decode16(b, true)?,
        _ => decode8(b.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(b))?,
    };
    parse(input)
}

fn decode8(mut b: &[u8]) -> Result<Text, &'static str> {
    let mut out = Vec::new();
    loop {
        match std::str::from_utf8(b) {
            Ok(s) => {
                out.extend(s.encode_utf16());
                return Ok(out);
            }
            Err(e) => {
                let (valid, tail) = b.split_at(e.valid_up_to());
                out.extend(
                    std::str::from_utf8(valid)
                        .map_err(|_| "invalid UTF-8")?
                        .encode_utf16(),
                );
                // json.loads(bytes) uses UTF-8 with surrogatepass.
                if let [0xed, hi @ 0xa0..=0xbf, lo @ 0x80..=0xbf, rest @ ..] = tail {
                    out.push(0xd000 | (u16::from(*hi & 63) << 6) | u16::from(*lo & 63));
                    b = rest;
                } else {
                    return Err("invalid UTF-8");
                }
            }
        }
    }
}

fn decode16(b: &[u8], le: bool) -> Result<Text, &'static str> {
    if b.len() % 2 != 0 {
        return Err("invalid UTF-16");
    }
    Ok(b.chunks_exact(2)
        .map(|c| {
            if le {
                u16::from_le_bytes([c[0], c[1]])
            } else {
                u16::from_be_bytes([c[0], c[1]])
            }
        })
        .collect())
}
fn decode32(b: &[u8], le: bool) -> Result<Text, &'static str> {
    if b.len() % 4 != 0 {
        return Err("invalid UTF-32");
    }
    let mut out = Vec::new();
    for c in b.chunks_exact(4) {
        let bytes = [c[0], c[1], c[2], c[3]];
        let n = if le {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        };
        if n <= 0xffff {
            out.push(n as u16);
        } else {
            out.extend_from_slice(
                char::from_u32(n)
                    .ok_or("invalid UTF-32")?
                    .encode_utf16(&mut [0; 2]),
            );
        }
    }
    Ok(out)
}

pub fn parse_text(s: &str) -> Result<Value, &'static str> {
    parse(s.encode_utf16().collect())
}
fn parse(input: Text) -> Result<Value, &'static str> {
    let mut p = Parser(&input);
    let value = p.value(0)?;
    p.space();
    if p.0.is_empty() {
        Ok(value)
    } else {
        Err("trailing JSON data")
    }
}

struct Parser<'a>(&'a [u16]);
impl Parser<'_> {
    fn peek(&self) -> u16 {
        self.0.first().copied().unwrap_or(0)
    }
    fn next(&mut self) -> Result<u16, &'static str> {
        let (first, rest) = self.0.split_first().ok_or("unexpected end of JSON")?;
        self.0 = rest;
        Ok(*first)
    }
    fn eat(&mut self, c: u8) -> bool {
        if self.peek() == u16::from(c) {
            self.0 = &self.0[1..];
            true
        } else {
            false
        }
    }
    fn space(&mut self) {
        while matches!(self.peek(), 9 | 10 | 13 | 32) {
            self.0 = &self.0[1..];
        }
    }
    fn keyword(&mut self, k: &[u8]) -> bool {
        if self.0.len() < k.len() || !self.0.iter().zip(k).all(|(x, y)| *x == u16::from(*y)) {
            return false;
        }
        self.0 = &self.0[k.len()..];
        true
    }
    fn string(&mut self) -> Result<Text, &'static str> {
        if !self.eat(b'"') {
            return Err("expected JSON string");
        }
        let mut out = Vec::new();
        loop {
            match self.next()? {
                34 => return Ok(out),
                92 => out.push(match self.next()? {
                    c @ (34 | 47 | 92) => c,
                    98 => 8,
                    102 => 12,
                    110 => 10,
                    114 => 13,
                    116 => 9,
                    117 => {
                        let mut n = 0;
                        for _ in 0..4 {
                            n = n * 16
                                + match self.next()? {
                                    c @ 48..=57 => c - 48,
                                    c @ 65..=70 => c - 55,
                                    c @ 97..=102 => c - 87,
                                    _ => return Err("invalid JSON Unicode escape"),
                                };
                        }
                        n
                    }
                    _ => return Err("invalid JSON escape"),
                }),
                0..=31 => return Err("invalid JSON control character"),
                c => out.push(c),
            }
        }
    }
    fn digits(&mut self) -> Result<usize, &'static str> {
        let n = self
            .0
            .iter()
            .take_while(|&&c| (48..=57).contains(&c))
            .count();
        self.0 = &self.0[n..];
        if n > 0 {
            Ok(n)
        } else {
            Err("expected digits")
        }
    }
    fn number(&mut self) -> Result<Value, &'static str> {
        let start = self.0;
        self.eat(b'-');
        let digits = if self.eat(b'0') { 1 } else { self.digits()? };
        let mut fraction = self.eat(b'.');
        if fraction {
            self.digits()?;
        }
        if self.eat(b'e') || self.eat(b'E') {
            fraction = true;
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            self.digits()?;
        }
        let s: String = start[..start.len() - self.0.len()]
            .iter()
            .map(|&c| char::from(c as u8))
            .collect();
        if fraction {
            Ok(Value::Float(s.parse().map_err(|_| "invalid float")?))
        } else if digits > 4300 {
            Err("JSON integer exceeds Python digit limit")
        } else if s == "-0" {
            Ok(Value::Int("0".into()))
        } else {
            Ok(Value::Int(s))
        }
    }
    fn value(&mut self, depth: usize) -> Result<Value, &'static str> {
        if depth > 970 {
            return Err("JSON recursion limit");
        }
        self.space();
        if self.eat(b'{') {
            let mut fields = IndexMap::new();
            self.space();
            if !self.eat(b'}') {
                loop {
                    self.space();
                    let key = self.string()?;
                    self.space();
                    if !self.eat(b':') {
                        return Err("expected JSON colon");
                    }
                    fields.insert(key, self.value(depth + 1)?);
                    self.space();
                    if self.eat(b'}') {
                        break;
                    }
                    if !self.eat(b',') {
                        return Err("expected JSON comma");
                    }
                }
            }
            Ok(Value::Object(fields))
        } else if self.eat(b'[') {
            let mut values = Vec::new();
            self.space();
            if !self.eat(b']') {
                loop {
                    values.push(self.value(depth + 1)?);
                    self.space();
                    if self.eat(b']') {
                        break;
                    }
                    if !self.eat(b',') {
                        return Err("expected JSON comma");
                    }
                }
            }
            Ok(Value::List(values))
        } else if self.peek() == 34 {
            self.string().map(Value::String)
        } else if self.keyword(b"null") {
            Ok(Value::Null)
        } else if self.keyword(b"true") {
            Ok(Value::Bool(true))
        } else if self.keyword(b"false") {
            Ok(Value::Bool(false))
        } else if self.keyword(b"NaN") {
            Ok(Value::Float(f64::NAN))
        } else if self.keyword(b"Infinity") {
            Ok(Value::Float(f64::INFINITY))
        } else if self.keyword(b"-Infinity") {
            Ok(Value::Float(f64::NEG_INFINITY))
        } else {
            self.number()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_payload_preserves_python_serialization() {
        let value = parse_text(r#"{"product_id":[true, null,"it's",1e-7],"n":0,"s":"🚀\u0000","n":987654321098765432109876543210}"#).unwrap();
        assert_eq!(
            value.get("product_id").unwrap().str_value().unwrap(),
            "[True, None, \"it's\", 1e-07]"
        );
        assert_eq!(
            value.dump(true).unwrap(),
            r#"{"product_id": [true, null, "it's", 1e-07], "n": 987654321098765432109876543210, "s": "\ud83d\ude80\u0000"}"#
        );
        assert_eq!(
            value.dump(false).unwrap(),
            r#"{"product_id":[true,null,"it's",1e-07],"n":987654321098765432109876543210,"s":"🚀\u0000"}"#
        );
    }

    #[test]
    fn permissive_input_is_not_always_valid_response_json() {
        let specials = parse_text(r#"[NaN, Infinity, -1e999, "\udc00"]"#).unwrap();
        assert_eq!(
            specials.dump(true).unwrap(),
            r#"[NaN, Infinity, -Infinity, "\udc00"]"#
        );
        assert!(specials.dump(false).is_err());
        assert!(parse_text(r#""\udc00""#).unwrap().str_value().is_err());
    }

    #[test]
    fn raw_bytes_can_be_utf16_even_without_content_type() {
        let utf16 = [0xff, 0xfe]
            .into_iter()
            .chain(r#"{"product_id":null}"#.encode_utf16().flat_map(u16::to_le_bytes))
            .collect::<Vec<_>>();
        assert_eq!(
            parse_bytes(&utf16)
                .unwrap()
                .get("product_id")
                .unwrap()
                .str_value()
                .unwrap(),
            "None"
        );
        for invalid in [
            "",
            "{",
            "[1,]",
            "00",
            "truefalse",
            "{} {}",
            "\"\\u00xz\"",
            "1e+-2",
        ] {
            assert!(
                parse_text(invalid).is_err(),
                "unexpectedly accepted {invalid:?}"
            );
        }
    }
}
