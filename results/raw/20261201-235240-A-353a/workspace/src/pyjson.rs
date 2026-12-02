//! The Redis wire format uses Python's json.dumps defaults (ASCII, insertion order,
//! spaces after separators), and cart field names use Python's str(), not JSON.
use indexmap::IndexMap;
use std::fmt::Write;

#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    String(Vec<u32>),
    List(Vec<Value>),
    Object(IndexMap<Vec<u32>, Value>),
}

impl Value {
    pub fn object(fields: impl IntoIterator<Item = (impl AsRef<str>, Value)>) -> Self {
        Self::Object(
            fields
                .into_iter()
                .map(|(key, value)| (codepoints(key.as_ref()), value))
                .collect(),
        )
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Self::Object(fields) => fields.get(&codepoints(key)),
            _ => None,
        }
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::String(codepoints(s))
    }
}

fn codepoints(s: &str) -> Vec<u32> {
    s.chars().map(u32::from).collect()
}

fn decode(bytes: &[u8]) -> Result<Vec<u32>, &'static str> {
    let utf32 = match bytes {
        [0, 0, 0xfe, 0xff, ..] => Some((false, 4)),
        [0xff, 0xfe, 0, 0, ..] => Some((true, 4)),
        [0, 0, ..] if bytes.len() >= 4 => Some((false, 0)),
        [_, 0, 0, 0, ..] => Some((true, 0)),
        _ => None,
    };
    if let Some((le, bom)) = utf32 {
        let bytes = &bytes[bom..];
        if bytes.len() % 4 != 0 {
            return Err("truncated UTF-32 JSON");
        }
        return bytes
            .chunks_exact(4)
            .map(|b| {
                let b: [u8; 4] = b.try_into().unwrap();
                let cp = if le {
                    u32::from_le_bytes(b)
                } else {
                    u32::from_be_bytes(b)
                };
                if cp > 0x10ffff {
                    Err("invalid UTF-32 JSON")
                } else {
                    Ok(cp)
                }
            })
            .collect();
    }
    let utf16 = match bytes {
        [0xfe, 0xff, ..] => Some((false, 2)),
        [0xff, 0xfe, ..] => Some((true, 2)),
        [0, _, ..] => Some((false, 0)),
        [_, 0, ..] => Some((true, 0)),
        _ => None,
    };
    if let Some((le, bom)) = utf16 {
        let bytes = &bytes[bom..];
        if bytes.len() % 2 != 0 {
            return Err("truncated UTF-16 JSON");
        }
        return Ok(char::decode_utf16(bytes.chunks_exact(2).map(|b| {
            if le {
                u16::from_le_bytes([b[0], b[1]])
            } else {
                u16::from_be_bytes([b[0], b[1]])
            }
        }))
        .map(|c| {
            c.map(u32::from)
                .unwrap_or_else(|e| u32::from(e.unpaired_surrogate()))
        })
        .collect());
    }
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    // Python decodes JSON bytes with surrogatepass, retaining any encoded lone surrogates.
    let mut result = Vec::new();
    let mut bytes = bytes;
    loop {
        match std::str::from_utf8(bytes) {
            Ok(s) => {
                result.extend(s.chars().map(u32::from));
                return Ok(result);
            }
            Err(error) => {
                let (valid, rest) = bytes.split_at(error.valid_up_to());
                result.extend(std::str::from_utf8(valid).unwrap().chars().map(u32::from));
                if let [0xed, b @ 0xa0..=0xbf, c @ 0x80..=0xbf, tail @ ..] = rest {
                    result.push(0xd000 | (u32::from(b & 0x3f) << 6) | u32::from(c & 0x3f));
                    bytes = tail;
                } else {
                    return Err("invalid UTF-8 JSON");
                }
            }
        }
    }
}

pub fn loads(bytes: &[u8]) -> Result<Value, &'static str> {
    parse(&decode(bytes)?)
}

pub fn loads_str(s: &str) -> Result<Value, &'static str> {
    parse(&codepoints(s))
}

fn parse(cps: &[u32]) -> Result<Value, &'static str> {
    let mut parser = Parser { cps, at: 0 };
    let value = parser.value(0)?;
    parser.ws();
    if parser.at != cps.len() {
        return Err("unexpected data after JSON");
    }
    Ok(value)
}

struct Parser<'a> {
    cps: &'a [u32],
    at: usize,
}
const BAD: &str = "invalid JSON";

impl Parser<'_> {
    fn peek(&self) -> u32 {
        self.cps.get(self.at).copied().unwrap_or(u32::MAX)
    }
    fn is(&self, b: u8) -> bool {
        self.peek() == u32::from(b)
    }
    fn eat(&mut self, b: u8) -> bool {
        if !self.is(b) {
            return false;
        }
        self.at += 1;
        true
    }
    fn ws(&mut self) {
        while matches!(self.peek(), 9 | 10 | 13 | 32) {
            self.at += 1;
        }
    }

    fn word(&mut self, word: &[u8], value: Value) -> Result<Value, &'static str> {
        for &b in word {
            if !self.eat(b) {
                return Err(BAD);
            }
        }
        Ok(value)
    }

    fn value(&mut self, depth: usize) -> Result<Value, &'static str> {
        if depth >= 990 {
            return Err("JSON nesting too deep");
        }
        self.ws();
        match self.peek() {
            110 => self.word(b"null", Value::Null),
            116 => self.word(b"true", Value::Bool(true)),
            102 => self.word(b"false", Value::Bool(false)),
            78 => self.word(b"NaN", Value::Float(f64::NAN)),
            73 => self.word(b"Infinity", Value::Float(f64::INFINITY)),
            45 if self.cps.get(self.at + 1) == Some(&73) => {
                self.word(b"-Infinity", Value::Float(f64::NEG_INFINITY))
            }
            34 => self.string().map(Value::String),
            91 => {
                self.at += 1;
                self.ws();
                let mut list = Vec::new();
                if !self.eat(b']') {
                    loop {
                        list.push(self.value(depth + 1)?);
                        self.ws();
                        if self.eat(b']') {
                            break;
                        }
                        if !self.eat(b',') {
                            return Err(BAD);
                        }
                    }
                }
                Ok(Value::List(list))
            }
            123 => {
                self.at += 1;
                self.ws();
                let mut fields = IndexMap::new();
                if !self.eat(b'}') {
                    loop {
                        self.ws();
                        let key = self.string()?;
                        self.ws();
                        if !self.eat(b':') {
                            return Err(BAD);
                        }
                        fields.insert(key, self.value(depth + 1)?);
                        self.ws();
                        if self.eat(b'}') {
                            break;
                        }
                        if !self.eat(b',') {
                            return Err(BAD);
                        }
                    }
                }
                Ok(Value::Object(fields))
            }
            45 | 48..=57 => self.number(),
            _ => Err(BAD),
        }
    }

    fn hex(&mut self) -> Result<u32, &'static str> {
        let mut value = 0;
        for _ in 0..4 {
            value = value * 16
                + char::from_u32(self.peek())
                    .and_then(|c| c.to_digit(16))
                    .ok_or(BAD)?;
            self.at += 1;
        }
        Ok(value)
    }

    fn string(&mut self) -> Result<Vec<u32>, &'static str> {
        if !self.eat(b'"') {
            return Err(BAD);
        }
        let mut s = Vec::new();
        loop {
            let cp = self.peek();
            self.at += 1;
            match cp {
                34 => return Ok(s),
                0..=31 | u32::MAX => return Err(BAD),
                92 => {
                    let escaped = self.peek();
                    self.at += 1;
                    s.push(match escaped {
                        34 | 47 | 92 => escaped,
                        98 => 8,
                        102 => 12,
                        110 => 10,
                        114 => 13,
                        116 => 9,
                        117 => {
                            let first = self.hex()?;
                            let saved = self.at;
                            if (0xd800..=0xdbff).contains(&first)
                                && self.eat(b'\\')
                                && self.eat(b'u')
                            {
                                let next = self.hex()?;
                                if (0xdc00..=0xdfff).contains(&next) {
                                    s.push(0x10000 + ((first - 0xd800) << 10) + next - 0xdc00);
                                    continue;
                                }
                            }
                            self.at = saved;
                            first
                        }
                        _ => return Err(BAD),
                    });
                }
                _ => s.push(cp),
            }
        }
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while matches!(self.peek(), 48..=57) {
            self.at += 1;
        }
        self.at - start
    }

    fn number(&mut self) -> Result<Value, &'static str> {
        let start = self.at;
        self.eat(b'-');
        let digits = if self.eat(b'0') { 1 } else { self.digits() };
        if digits == 0 {
            return Err(BAD);
        }
        let mut float = self.eat(b'.');
        if float && self.digits() == 0 {
            return Err(BAD);
        }
        if self.eat(b'e') || self.eat(b'E') {
            float = true;
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            if self.digits() == 0 {
                return Err(BAD);
            }
        }
        let text: String = self.cps[start..self.at]
            .iter()
            .map(|&cp| cp as u8 as char)
            .collect();
        if float {
            return text.parse().map(Value::Float).map_err(|_| BAD);
        }
        if digits > 4300 {
            return Err("integer exceeds the Python JSON digit limit");
        }
        Ok(Value::Int(if text == "-0" { "0".into() } else { text }))
    }
}

pub fn float_text(f: f64) -> String {
    if f.is_nan() {
        return "nan".into();
    }
    if f.is_infinite() {
        return if f.is_sign_negative() { "-inf" } else { "inf" }.into();
    }
    let mut buf = ryu::Buffer::new();
    let r = buf.format_finite(f);
    let (neg, r) = r.strip_prefix('-').map_or(("", r), |s| ("-", s));
    if f == 0.0 {
        return format!("{neg}0.0");
    }
    let (m, e) = r
        .split_once('e')
        .map_or((r, 0), |(m, e)| (m, e.parse::<i32>().unwrap()));
    let point = m.find('.').unwrap_or(m.len()) as i32 + e;
    let digits = m.replace('.', "");
    let leading = digits.len() - digits.trim_start_matches('0').len();
    let digits = digits.trim_matches('0');
    let exponent = point - leading as i32 - 1;
    if !(-4..16).contains(&exponent) {
        let fraction = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        return format!("{neg}{}{fraction}e{exponent:+03}", &digits[..1]);
    }
    let point = exponent + 1;
    if point <= 0 {
        format!("{neg}0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!(
            "{neg}{digits}{}.0",
            "0".repeat(point as usize - digits.len())
        )
    } else {
        let (left, right) = digits.split_at(point as usize);
        format!("{neg}{left}.{right}")
    }
}

#[derive(Clone, Copy)]
enum Format {
    Redis,
    Response,
    Repr,
}

fn escape(out: &mut String, cp: u32) {
    if cp > 0xffff {
        let x = cp - 0x10000;
        write!(
            out,
            "\\u{:04x}\\u{:04x}",
            0xd800 + (x >> 10),
            0xdc00 + (x & 0x3ff)
        )
        .unwrap();
    } else {
        write!(out, "\\u{cp:04x}").unwrap();
    }
}

fn quote(out: &mut String, s: &[u32], format: Format) -> Result<(), &'static str> {
    let repr = matches!(format, Format::Repr);
    let q = if repr && s.contains(&39) && !s.contains(&34) {
        '"'
    } else if repr {
        '\''
    } else {
        '"'
    };
    out.push(q);
    for &cp in s {
        match cp {
            cp if cp == q as u32 => {
                out.push('\\');
                out.push(q);
            }
            92 => out.push_str("\\\\"),
            9 => out.push_str("\\t"),
            10 => out.push_str("\\n"),
            13 => out.push_str("\\r"),
            8 if !repr => out.push_str("\\b"),
            12 if !repr => out.push_str("\\f"),
            cp if matches!(format, Format::Redis) && cp >= 127 => escape(out, cp),
            cp if repr && (cp < 32 || cp == 127 || !printable(cp)) => {
                if cp <= 0xff {
                    write!(out, "\\x{cp:02x}").unwrap();
                } else if cp <= 0xffff {
                    escape(out, cp);
                } else {
                    write!(out, "\\U{cp:08x}").unwrap();
                }
            }
            cp if cp < 32 => escape(out, cp),
            _ => out.push(char::from_u32(cp).ok_or("cannot encode surrogate in UTF-8")?),
        }
    }
    out.push(q);
    Ok(())
}

fn printable(cp: u32) -> bool {
    use unicode_general_category::{GeneralCategory::*, get_general_category};
    cp == 32
        || char::from_u32(cp).is_some_and(|c| {
            !matches!(
                get_general_category(c),
                Control
                    | Format
                    | PrivateUse
                    | Surrogate
                    | Unassigned
                    | LineSeparator
                    | ParagraphSeparator
                    | SpaceSeparator
            )
        })
}

fn write_value(out: &mut String, value: &Value, format: Format) -> Result<(), &'static str> {
    let repr = matches!(format, Format::Repr);
    let compact = matches!(format, Format::Response);
    let comma = if compact { "," } else { ", " };
    let colon = if compact { ":" } else { ": " };
    match value {
        Value::Null => out.push_str(if repr { "None" } else { "null" }),
        Value::Bool(true) => out.push_str(if repr { "True" } else { "true" }),
        Value::Bool(false) => out.push_str(if repr { "False" } else { "false" }),
        Value::Int(s) => out.push_str(s),
        Value::Float(f) if f.is_finite() || repr => out.push_str(&float_text(*f)),
        Value::Float(_) if compact => return Err("non-finite JSON number"),
        Value::Float(f) => out.push_str(if f.is_nan() {
            "NaN"
        } else if f.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        }),
        Value::String(s) => quote(out, s, format)?,
        Value::List(values) => {
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push_str(comma);
                }
                write_value(out, item, format)?;
            }
            out.push(']');
        }
        Value::Object(fields) => {
            out.push('{');
            for (index, (key, item)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push_str(comma);
                }
                quote(out, key, format)?;
                out.push_str(colon);
                write_value(out, item, format)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub fn str(value: &Value) -> Result<String, &'static str> {
    match value {
        Value::String(s) => s
            .iter()
            .map(|&cp| char::from_u32(cp).ok_or("cannot encode surrogate in Redis key"))
            .collect(),
        _ => {
            let mut result = String::new();
            write_value(&mut result, value, Format::Repr)?;
            Ok(result)
        }
    }
}

pub fn dumps(value: &Value) -> String {
    let mut result = String::new();
    write_value(&mut result, value, Format::Redis).expect("ASCII JSON serialization");
    result
}

pub fn response(value: &Value) -> Result<String, &'static str> {
    let mut result = String::new();
    write_value(&mut result, value, Format::Response)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_wire_format_preserves_python_types_and_key_order() {
        let source = r#"{"product_id":[true,"é🦀",null],"large":123456789123456789123456789,"n":1e-7,"negative_zero":-0.0,"tag":"old","tag":"new"}"#;
        let body = loads_str(source).unwrap();
        assert_eq!(
            str(body.get("product_id").unwrap()).unwrap(),
            "[True, 'é🦀', None]"
        );
        assert_eq!(
            dumps(&body),
            r#"{"product_id": [true, "\u00e9\ud83e\udd80", null], "large": 123456789123456789123456789, "n": 1e-07, "negative_zero": -0.0, "tag": "new"}"#
        );
        assert_eq!(
            response(&body).unwrap(),
            r#"{"product_id":[true,"é🦀",null],"large":123456789123456789123456789,"n":1e-07,"negative_zero":-0.0,"tag":"new"}"#
        );
    }

    #[test]
    fn exceptional_values_can_be_stored_but_not_returned() {
        for input in [r#""\ud800""#, "NaN", "Infinity", "-Infinity"] {
            let body = loads_str(input).unwrap();
            assert_eq!(dumps(&body), input);
            assert!(response(&body).is_err());
        }
        assert!(loads_str("[1,]").is_err());
        assert!(loads_str("01").is_err());
    }
}
