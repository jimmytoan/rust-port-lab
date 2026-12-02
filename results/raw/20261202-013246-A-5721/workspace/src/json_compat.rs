//! Redis holds the Python service's JSON format, which is not the compact JSON
//! used on HTTP responses. Keep its separators, Unicode escapes and number forms.
use std::{borrow::Cow, fmt::Write};

use serde_json::{Number, Value};

use crate::ApiError;

pub fn parse(bytes: &[u8]) -> Result<Value, ApiError> {
    let text = decode(bytes)?;
    check_depth(&text)?;
    let value = parse_serde(&text)
        .or_else(|error| {
            // json.loads accepts these three extra literals. Convert them to numeric
            // tokens for the parser, using a marker not present in the original input
            // to distinguish NaN from finite numbers and overflowing floats.
            let marker = (0..)
                .map(|i| format!("999998{i}999999"))
                .find(|m| !text.contains(m))
                .unwrap();
            let stand_in = format!("0e+{marker}");
            let mut replaced = String::new();
            let mut rest = text.as_ref();
            let mut was_value_start = true;
            let mut in_string = false;
            let mut escaped = false;
            let mut changed = false;
            while let Some(c) = rest.chars().next() {
                if !in_string && was_value_start {
                    if let Some((literal, number)) = [
                        ("NaN", stand_in.as_str()),
                        ("Infinity", "1e+9999"),
                        ("-Infinity", "-1e+9999"),
                    ]
                    .into_iter()
                    .find(|(literal, _)| rest.starts_with(literal))
                    {
                        replaced.push_str(number);
                        rest = &rest[literal.len()..];
                        was_value_start = false;
                        changed = true;
                        continue;
                    }
                }
                if in_string {
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == '"' {
                        in_string = false;
                    }
                } else if c == '"' {
                    in_string = true;
                }
                was_value_start =
                    !in_string && matches!(c, ':' | '[' | ',' | ' ' | '\t' | '\r' | '\n');
                replaced.push(c);
                rest = &rest[c.len_utf8()..];
            }
            if !changed {
                return Err(error);
            }
            let mut value = parse_serde(&replaced)?;
            replace_nan(&mut value, &stand_in);
            Ok(value)
        })
        .map_err(ApiError::internal)?;
    check_integers(&value)?;
    Ok(value)
}

fn parse_serde(text: &str) -> serde_json::Result<Value> {
    use serde::Deserialize;
    let mut deserializer = serde_json::Deserializer::from_str(text);
    deserializer.disable_recursion_limit();
    let value = Value::deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
}

fn replace_nan(value: &mut Value, stand_in: &str) {
    match value {
        Value::Number(n) if n.as_str() == stand_in => {
            *n = Number::from_string_unchecked("NaN".into())
        }
        Value::Object(m) => m.values_mut().for_each(|v| replace_nan(v, stand_in)),
        Value::Array(a) => a.iter_mut().for_each(|v| replace_nan(v, stand_in)),
        _ => (),
    }
}

fn is_float(n: &Number) -> bool {
    n.as_str().contains(['.', 'e', 'E']) || n.as_str() == "NaN"
}

fn check_integers(value: &Value) -> Result<(), ApiError> {
    match value {
        Value::Number(n) if !is_float(n) && n.as_str().trim_start_matches('-').len() > 4300 => {
            return Err(ApiError::internal(
                "integer string conversion exceeds 4300 digits",
            ));
        }
        Value::Array(a) => a.iter().try_for_each(check_integers)?,
        Value::Object(m) => m.values().try_for_each(check_integers)?,
        _ => (),
    }
    Ok(())
}

fn check_depth(text: &str) -> Result<(), ApiError> {
    let (mut quoted, mut escaped, mut depth) = (false, false, 0usize);
    for b in text.bytes() {
        if escaped {
            escaped = false;
        } else if b == b'"' {
            quoted = !quoted;
        } else if quoted {
            escaped = b == b'\\';
        } else if matches!(b, b'[' | b'{') {
            depth += 1;
            if depth > 990 {
                return Err(ApiError::internal("JSON nesting too deep"));
            }
        } else if matches!(b, b']' | b'}') {
            depth = depth.saturating_sub(1);
        }
    }
    Ok(())
}

fn decode(bytes: &[u8]) -> Result<Cow<'_, str>, ApiError> {
    // Detect BOMs and the BOM-less UTF-16/32 encodings accepted by Python json.loads.
    let (width, le, bom) = match bytes {
        [0, 0, 0xfe, 0xff, ..] => (4, false, 4),
        [0xff, 0xfe, 0, 0, ..] => (4, true, 4),
        [0xfe, 0xff, ..] => (2, false, 2),
        [0xff, 0xfe, ..] => (2, true, 2),
        [0xef, 0xbb, 0xbf, ..] => (1, false, 3),
        [0, 0, _, _, ..] => (4, false, 0),
        [_, 0, 0, 0, ..] => (4, true, 0),
        [0, _, ..] => (2, false, 0),
        [_, 0, ..] => (2, true, 0),
        _ => (1, false, 0),
    };
    let bytes = &bytes[bom..];
    match width {
        1 => std::str::from_utf8(bytes)
            .map(Cow::Borrowed)
            .map_err(ApiError::internal),
        2 if bytes.len() % 2 == 0 => {
            let units: Vec<_> = bytes
                .chunks_exact(2)
                .map(|p| {
                    let unit = [p[0], p[1]];
                    if le {
                        u16::from_le_bytes(unit)
                    } else {
                        u16::from_be_bytes(unit)
                    }
                })
                .collect();
            String::from_utf16(&units)
                .map(Cow::Owned)
                .map_err(ApiError::internal)
        }
        4 if bytes.len() % 4 == 0 => bytes
            .chunks_exact(4)
            .map(|p| {
                let unit: [u8; 4] = p.try_into().unwrap();
                let n = if le {
                    u32::from_le_bytes(unit)
                } else {
                    u32::from_be_bytes(unit)
                };
                char::from_u32(n).ok_or_else(|| ApiError::internal("invalid UTF-32 character"))
            })
            .collect::<Result<String, _>>()
            .map(Cow::Owned),
        _ => Err(ApiError::internal("truncated JSON encoding")),
    }
}

// Normalize numbers from stored cart values for an HTTP JSON response. The
// response encoder rejects non-finite floats, even though Redis can store them.
pub fn normalize(mut v: Value) -> Result<Value, ApiError> {
    fn visit(v: &mut Value) -> Result<(), ApiError> {
        match v {
            Value::Array(a) => a.iter_mut().try_for_each(visit),
            Value::Object(m) => m.values_mut().try_for_each(visit),
            Value::Number(n) => {
                let normalized = format_number(n, false);
                if matches!(normalized.as_str(), "Infinity" | "-Infinity" | "NaN") {
                    return Err(ApiError::internal("non-finite cart value"));
                }
                *n = Number::from_string_unchecked(normalized);
                Ok(())
            }
            _ => Ok(()),
        }
    }
    visit(&mut v)?;
    Ok(v)
}

fn format_number(n: &Number, repr: bool) -> String {
    let s = n.as_str();
    if !is_float(n) {
        return if s == "-0" { "0" } else { s }.into();
    }
    let f = s.parse::<f64>().unwrap_or(f64::NAN);
    if f.is_nan() {
        return if repr { "nan" } else { "NaN" }.into();
    }
    if f.is_infinite() {
        let inf = if repr { "inf" } else { "Infinity" };
        return if f.is_sign_negative() {
            format!("-{inf}")
        } else {
            inf.into()
        };
    }
    let shortest = format!("{f:?}");
    if let Some((sig, exp)) = shortest.split_once('e') {
        let exp = exp.parse::<i32>().unwrap();
        format!("{sig}e{exp:+03}")
    } else {
        shortest
    }
}

pub fn python_dump(v: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, v, false);
    out
}

pub fn python_str(v: &Value) -> String {
    if let Value::String(s) = v {
        return s.clone();
    }
    let mut out = String::new();
    write_value(&mut out, v, true);
    out
}

fn write_value(out: &mut String, v: &Value, repr: bool) {
    match v {
        Value::Null => out.push_str(if repr { "None" } else { "null" }),
        Value::Bool(true) => out.push_str(if repr { "True" } else { "true" }),
        Value::Bool(false) => out.push_str(if repr { "False" } else { "false" }),
        Value::Number(n) => out.push_str(&format_number(n, repr)),
        Value::String(s) => write_string(out, s, repr),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value(out, item, repr);
            }
            out.push(']');
        }
        Value::Object(items) => {
            out.push('{');
            for (i, (key, item)) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_string(out, key, repr);
                out.push_str(": ");
                write_value(out, item, repr);
            }
            out.push('}');
        }
    }
}

fn write_string(out: &mut String, s: &str, repr: bool) {
    let quote = if !repr || (s.contains('\'') && !s.contains('"')) {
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
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x08' if !repr => out.push_str("\\b"),
            '\x0c' if !repr => out.push_str("\\f"),
            c if repr && !is_printable(c) => match c as u32 {
                n @ 0..=0xff => write!(out, "\\x{n:02x}").unwrap(),
                n @ 0x100..=0xffff => write!(out, "\\u{n:04x}").unwrap(),
                n => write!(out, "\\U{n:08x}").unwrap(),
            },
            c if !repr && !((' '..='~').contains(&c)) => {
                for n in c.encode_utf16(&mut [0; 2]) {
                    write!(out, "\\u{n:04x}").unwrap();
                }
            }
            c => out.push(c),
        }
    }
    out.push(quote);
}

fn is_printable(c: char) -> bool {
    use unicode_general_category::{GeneralCategory::*, get_general_category};
    c == ' '
        || !matches!(
            get_general_category(c),
            Control
                | Format
                | Unassigned
                | PrivateUse
                | LineSeparator
                | ParagraphSeparator
                | SpaceSeparator
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_python_redis_format() {
        let value = parse(br#"{"product_id":true,"extra":["\u00e9\u0000\ud83d\ude80",1e-6,2e16,-0.0,-0,123456789012345678901234567890]}"#).unwrap();
        assert_eq!(python_str(&value["product_id"]), "True");
        assert_eq!(
            python_dump(&value),
            r#"{"product_id": true, "extra": ["\u00e9\u0000\ud83d\ude80", 1e-06, 2e+16, -0.0, 0, 123456789012345678901234567890]}"#
        );
    }

    #[test]
    fn nonfinite_values_are_stored_but_not_returned() {
        let value = parse(br#"[NaN,Infinity,-Infinity,1e400,"NaN"]"#).unwrap();
        assert_eq!(
            python_dump(&value),
            r#"[NaN, Infinity, -Infinity, Infinity, "NaN"]"#
        );
        assert!(normalize(value).is_err());
        assert!(parse(b"[-NaN]").is_err());
    }
}
