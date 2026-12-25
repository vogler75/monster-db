//! JSON numbers never pass through an IEEE float during validation, comparison or storage.
//! Retain the source text separately for JSON. JSONB uses a stable, lossless encoding.
use crate::error::{Error, Result};
use std::collections::BTreeMap;

pub const MAX_DOCUMENT: usize = 1 << 20;
const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 131_072;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Doc {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Doc>),
    Object(BTreeMap<String, Doc>),
}

fn invalid() -> Error {
    Error::new("22P02", "invalid JSON input")
}
fn too_large() -> Error {
    Error::limit("JSON document exceeds size, depth or node limit")
}

/// JSONB number canonicalization. Restrict exponent expansion before allocating.
/// The spelling retained in JSON columns is independent of this representation.
fn number(s: &str, remaining: &mut usize) -> Result<String> {
    let overflow = || Error::new("22003", "JSON number out of range");
    let digits = s.trim_start_matches('-');
    let (mantissa, exp) = match digits.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().map_err(|_| overflow())?),
        None => (digits, 0),
    };
    if exp.unsigned_abs() > 16384 || mantissa.len() > 16384 {
        return Err(overflow());
    }
    let raw = mantissa.replace('.', "");
    let v = raw.trim_start_matches('0');
    if v.is_empty() {
        return Ok("0".into());
    }
    let point =
        mantissa.find('.').unwrap_or(mantissa.len()) as i32 + exp - (raw.len() - v.len()) as i32;
    let v = v.trim_end_matches('0');
    let len = (v.len() as i32).max(point) - point.min(0);
    if len > 32768 {
        return Err(overflow());
    }
    *remaining = remaining.checked_sub(len as usize).ok_or_else(too_large)?;
    let mut out = String::new();
    if s.starts_with('-') {
        out.push('-')
    }
    if point <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-point) as usize));
        out.push_str(v);
    } else if (point as usize) >= v.len() {
        out.push_str(v);
        out.extend(std::iter::repeat_n('0', point as usize - v.len()));
    } else {
        out.push_str(&v[..point as usize]);
        out.push('.');
        out.push_str(&v[point as usize..]);
    }
    Ok(out)
}

struct Reader<'a> {
    text: &'a str,
    binary: bool,
    budget: usize,
    nodes: usize,
}
impl Reader<'_> {
    fn space(&mut self) {
        self.text = self.text.trim_start_matches([' ', '\n', '\r', '\t']);
    }
    fn eat(&mut self, s: &str) -> bool {
        if let Some(t) = self.text.strip_prefix(s) {
            self.text = t;
            true
        } else {
            false
        }
    }
    fn string(&mut self) -> Result<String> {
        let mut input = serde_json::Deserializer::from_str(self.text).into_iter::<String>();
        let s = input.next().ok_or_else(invalid)?.map_err(|_| invalid())?;
        if self.binary && s.contains('\0') {
            return Err(Error::new("22P05", "JSONB cannot contain a NUL character"));
        }
        self.text = &self.text[input.byte_offset()..];
        Ok(s)
    }
    fn read(&mut self, depth: usize) -> Result<Doc> {
        self.nodes += 1;
        if self.nodes > MAX_NODES || depth > MAX_DEPTH {
            return Err(too_large());
        }
        self.space();
        if self.eat("{") {
            let mut fields = BTreeMap::new();
            self.space();
            if !self.eat("}") {
                loop {
                    self.space();
                    let key = self.string()?;
                    self.space();
                    if !self.eat(":") {
                        return Err(invalid());
                    }
                    let value = self.read(depth + 1)?;
                    fields.insert(key, value);
                    self.space();
                    if self.eat("}") {
                        break;
                    }
                    if !self.eat(",") {
                        return Err(invalid());
                    }
                }
            }
            Ok(Doc::Object(fields))
        } else if self.eat("[") {
            let mut values = vec![];
            self.space();
            if !self.eat("]") {
                loop {
                    values.push(self.read(depth + 1)?);
                    self.space();
                    if self.eat("]") {
                        break;
                    }
                    if !self.eat(",") {
                        return Err(invalid());
                    }
                }
            }
            Ok(Doc::Array(values))
        } else if self.eat("true") {
            Ok(Doc::Bool(true))
        } else if self.eat("false") {
            Ok(Doc::Bool(false))
        } else if self.eat("null") {
            Ok(Doc::Null)
        } else if self.text.starts_with('"') {
            self.string().map(Doc::String)
        } else {
            // Validate the grammar without converting decimal literals to f64.
            let n = self
                .text
                .bytes()
                .take_while(|c| matches!(c, b'0'..=b'9' | b'-' | b'+' | b'e' | b'E' | b'.'))
                .count();
            if n == 0 {
                return Err(invalid());
            }
            let (s, rest) = self.text.split_at(n);
            serde_json::from_str::<&serde_json::value::RawValue>(s).map_err(|_| invalid())?;
            self.text = rest;
            Ok(Doc::Number(if self.binary {
                number(s, &mut self.budget)?
            } else {
                s.into()
            }))
        }
    }
}

impl Doc {
    pub fn parse(text: &str, binary: bool) -> Result<Self> {
        if text.len() > MAX_DOCUMENT {
            return Err(too_large());
        }
        let mut r = Reader {
            text,
            binary,
            budget: MAX_DOCUMENT,
            nodes: 0,
        };
        let doc = r.read(0)?;
        r.space();
        if !r.text.is_empty() {
            return Err(invalid());
        }
        Ok(doc)
    }
    pub fn validate(text: &str, binary: bool) -> Result<String> {
        let doc = Self::parse(text, binary)?;
        if binary {
            doc.encode()
        } else {
            Ok(text.into())
        }
    }
    fn write(&self, s: &mut String) -> Result<()> {
        match self {
            Doc::Null => s.push_str("null"),
            Doc::Bool(v) => s.push_str(if *v { "true" } else { "false" }),
            Doc::Number(v) => s.push_str(v),
            Doc::String(v) => s.push_str(&serde_json::to_string(v).map_err(Error::internal)?),
            Doc::Array(v) => {
                s.push('[');
                for (i, d) in v.iter().enumerate() {
                    if i > 0 {
                        s.push(',')
                    }
                    d.write(s)?;
                }
                s.push(']');
            }
            Doc::Object(v) => {
                s.push('{');
                for (i, (k, d)) in v.iter().enumerate() {
                    if i > 0 {
                        s.push(',')
                    }
                    s.push_str(&serde_json::to_string(k).map_err(Error::internal)?);
                    s.push(':');
                    d.write(s)?;
                }
                s.push('}');
            }
        }
        if s.len() > MAX_DOCUMENT {
            return Err(too_large());
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<String> {
        let mut s = String::new();
        self.write(&mut s)?;
        Ok(s)
    }
    pub fn kind(&self) -> &'static str {
        match self {
            Doc::Null => "null",
            Doc::Bool(_) => "boolean",
            Doc::Number(_) => "number",
            Doc::String(_) => "string",
            Doc::Array(_) => "array",
            Doc::Object(_) => "object",
        }
    }
    pub fn text(&self) -> Result<Option<String>> {
        Ok(match self {
            Doc::Null => None,
            Doc::String(s) => Some(s.clone()),
            _ => Some(self.encode()?),
        })
    }
    pub fn scalar(&self) -> Result<Option<String>> {
        if matches!(self, Doc::Array(_) | Doc::Object(_)) {
            return Err(Error::new("2203F", "JSON_VALUE expected a scalar"));
        }
        self.text()
    }
    pub fn element(&self, k: &str) -> Option<&Self> {
        match self {
            Doc::Object(m) => m.get(k),
            Doc::Array(v) => v.get(index(k, v.len())?),
            _ => None,
        }
    }
    pub fn path(&self, keys: &[String]) -> Option<&Self> {
        keys.iter().try_fold(self, |d, k| d.element(k))
    }
    pub fn exists(&self, k: &str) -> bool {
        match self {
            Doc::Object(m) => m.contains_key(k),
            Doc::Array(v) => v.iter().any(|d| matches!(d,Doc::String(s) if s==k)),
            Doc::String(s) => s == k,
            _ => false,
        }
    }
    pub fn contains(&self, other: &Self) -> Result<bool> {
        fn cmp(a: &Doc, b: &Doc, budget: &mut usize, outer: bool) -> Result<bool> {
            *budget = budget
                .checked_sub(1)
                .ok_or_else(|| Error::limit("JSON containment comparison limit"))?;
            match (a, b) {
                (Doc::Object(m), Doc::Object(n)) => {
                    for (k, v) in n {
                        if let Some(d) = m.get(k) {
                            if !cmp(d, v, budget, false)? {
                                return Ok(false);
                            }
                        } else {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                (Doc::Array(v), Doc::Array(w)) => {
                    for x in w {
                        let mut found = false;
                        for d in v {
                            if cmp(d, x, budget, false)? {
                                found = true;
                                break;
                            }
                        }
                        if !found {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                (Doc::Array(v), x) if outer && !matches!(x, Doc::Object(_)) => Ok(v.contains(x)),
                _ => Ok(a == b),
            }
        }
        cmp(self, other, &mut 2_000_000, true)
    }
    pub fn set(&mut self, keys: &[String], value: Doc, create: bool) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        if !matches!(self, Doc::Object(_) | Doc::Array(_)) {
            return Err(Error::invalid("cannot set a path in a scalar"));
        }
        let mut dst = self;
        for key in &keys[..keys.len() - 1] {
            dst = match dst {
                Doc::Object(m) => match m.get_mut(key) {
                    Some(d) => d,
                    None => return Ok(()),
                },
                Doc::Array(v) => match index(key, v.len()).and_then(|i| v.get_mut(i)) {
                    Some(d) => d,
                    None => return Ok(()),
                },
                _ => return Ok(()),
            }
        }
        let k = &keys[keys.len() - 1];
        match dst {
            Doc::Object(m) if create || m.contains_key(k) => {
                m.insert(k.clone(), value);
            }
            Doc::Array(v) => {
                let n = k
                    .parse::<i32>()
                    .map_err(|_| Error::invalid("invalid JSON array index"))?;
                if let Some(d) = index(k, v.len()).and_then(|i| v.get_mut(i)) {
                    *d = value
                } else if create {
                    if n < 0 {
                        v.insert(0, value)
                    } else {
                        v.push(value)
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
}

fn index(key: &str, len: usize) -> Option<usize> {
    let i = key.parse::<i32>().ok()?;
    if i < 0 {
        len.checked_sub(i.unsigned_abs() as usize)
    } else {
        Some(i as usize)
    }
}

fn quoted(text: &mut &str) -> Result<String> {
    let mut input = serde_json::Deserializer::from_str(text).into_iter::<String>();
    let v = input.next().ok_or_else(invalid)?.map_err(|_| invalid())?;
    *text = &text[input.byte_offset()..];
    Ok(v)
}

/// SQL/JSON paths distinguish object keys from numeric array indexes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    Key(String),
    Index(usize),
}

pub fn json_path(value: &str) -> Result<Vec<Step>> {
    let bad = || Error::invalid("expected JSON path with .name, .\"quoted key\" or [index]");
    let mut text = value.trim().strip_prefix('$').ok_or_else(bad)?;
    let mut keys = vec![];
    while !text.is_empty() {
        if keys.len() >= MAX_DEPTH {
            return Err(too_large());
        }
        if let Some(t) = text.strip_prefix('.') {
            text = t;
            let name = if text.starts_with('"') {
                quoted(&mut text)?
            } else {
                let n = text
                    .find(|c: char| !(c == '_' || c.is_alphanumeric()))
                    .unwrap_or(text.len());
                if n == 0 {
                    return Err(bad());
                }
                let s = &text[..n];
                text = &text[n..];
                s.to_owned()
            };
            keys.push(Step::Key(name));
        } else if let Some(t) = text.strip_prefix('[') {
            let (n, s) = t.split_once(']').ok_or_else(bad)?;
            keys.push(Step::Index(n.parse().map_err(|_| bad())?));
            text = s;
        } else {
            return Err(bad());
        }
    }
    Ok(keys)
}

pub fn select<'a>(doc: &'a Doc, path: &[Step]) -> Option<&'a Doc> {
    path.iter().try_fold(doc, |v, s| match (v, s) {
        (Doc::Object(m), Step::Key(k)) => m.get(k),
        (Doc::Array(a), Step::Index(i)) => a.get(*i),
        _ => None,
    })
}

pub fn pg_path(value: &str) -> Result<Vec<String>> {
    let bad = || Error::invalid("invalid PostgreSQL path array");
    let mut text = value
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(bad)?;
    let mut keys = vec![];
    while !text.is_empty() {
        if keys.len() >= MAX_DEPTH {
            return Err(too_large());
        }
        text = text.trim_start();
        if text.starts_with('"') {
            keys.push(quoted(&mut text)?);
            text = text.trim_start();
        } else {
            let n = text.find(',').unwrap_or(text.len());
            let k = text[..n].trim();
            if k.is_empty() {
                return Err(bad());
            }
            keys.push(k.to_owned());
            text = &text[n..];
        }
        if !text.is_empty() {
            text = text.strip_prefix(',').ok_or_else(bad)?;
            if text.is_empty() {
                return Err(bad());
            }
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_and_canonical() {
        let src = r#" { "b": 1, "b":9007199254740993, "a": [1.02000, 4e-4,-0.00,9E3,0.000000000000000000000000000000000001] } "#;
        assert_eq!(Doc::validate(src, false).unwrap(), src);
        assert_eq!(
            Doc::validate(src, true).unwrap(),
            r#"{"a":[1.02,0.0004,0,9000,0.000000000000000000000000000000000001],"b":9007199254740993}"#
        );
        assert_eq!(
            Doc::parse(src, false)
                .unwrap()
                .element("b")
                .unwrap()
                .text()
                .unwrap()
                .unwrap(),
            "9007199254740993"
        );
    }
    #[test]
    fn invalid_input() {
        for s in [
            "",
            "[1,]",
            "1.",
            "NaN",
            "01",
            "+1",
            "1e",
            "1 2",
            "1e1000000",
            r#""\u0000""#,
            r#""\uD800""#,
            r#"{"a":"\u0000","a":0}"#,
        ] {
            assert!(Doc::parse(s, true).is_err(), "{s}")
        }
        assert!(Doc::parse(&format!("{}0{}", "[".repeat(65), "]".repeat(65)), true).is_err());
    }
    #[test]
    fn paths_and_containment() {
        let mut d = Doc::parse(r#"{"a.b":{"x":[null,0,"z"]},"v":null}"#, true).unwrap();
        let p = json_path(r#"$."a.b".x[2]"#).unwrap();
        assert_eq!(
            select(&d, &p).unwrap().text().unwrap(),
            Some("z".to_owned())
        );
        assert!(d.exists("v") && !d.exists("a"));
        let keys = pg_path("{a.b,x,-1}").unwrap();
        d.set(&keys, Doc::Bool(true), true).unwrap();
        assert_eq!(d.path(&keys), Some(&Doc::Bool(true)));
        assert!(
            d.contains(&Doc::parse(r#"{"a.b":{"x":[true,null]}}"#, true).unwrap())
                .unwrap()
        );
        assert!(
            !d.contains(&Doc::parse(r#"{"x":[true]}"#, true).unwrap())
                .unwrap()
        );
    }
}
