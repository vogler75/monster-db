use super::parser::Predicate;
use crate::{
    error::Result,
    schema::View,
    table::Filter,
    value::{Row, Value},
};
use regex::Regex;
use std::cmp::Ordering;

pub(crate) fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    use Value::*;
    match (a, b) {
        (Bool(a), Bool(b)) => Some(a.cmp(b)),
        (Text(a), Text(b)) => Some(a.cmp(b)),
        (Int(a), Int(b)) | (Time(a), Time(b)) => Some(a.cmp(b)),
        (Uint(a), Uint(b)) => Some(a.cmp(b)),
        (Int(a), Uint(b)) => Some(i128::from(*a).cmp(&i128::from(*b))),
        (Uint(a), Int(b)) => Some(i128::from(*a).cmp(&i128::from(*b))),
        _ => a.number()?.partial_cmp(&b.number()?),
    }
}
enum Test<'a> {
    And(Vec<Test<'a>>),
    Or(Vec<Test<'a>>),
    Compare(Option<usize>, &'a str, &'a Value),
    Match(Option<usize>, &'a Regex, bool),
}
impl Test<'_> {
    fn accept(&self, r: &Row) -> bool {
        match self {
            Self::And(xs) => xs.iter().all(|x| x.accept(r)),
            Self::Or(xs) => xs.iter().any(|x| x.accept(r)),
            Self::Compare(index, op, v) => {
                let Some(i) = index else { return false };
                let Some(ord) = compare(&r[*i], v) else {
                    return false;
                };
                match *op {
                    "=" => ord.is_eq(),
                    "!=" => !ord.is_eq(),
                    "<" => ord.is_lt(),
                    "<=" => ord.is_le(),
                    ">" => ord.is_gt(),
                    ">=" => ord.is_ge(),
                    _ => false,
                }
            }
            Self::Match(i, re, positive) => {
                re.is_match(i.and_then(|i| r[i].text()).unwrap_or_default()) == *positive
            }
        }
    }
}
pub struct Scan<'a> {
    pub view: &'a View,
    pub filter: Filter,
    pub cols: Vec<usize>,
    test: Test<'a>,
}
impl<'a> Scan<'a> {
    pub fn new(view: &'a View, predicate: &'a Predicate) -> Result<Self> {
        let mut s = Self {
            view,
            filter: Filter::default(),
            cols: vec![view.time],
            test: Test::And(vec![]),
        };
        s.test = s.compile(predicate, true)?;
        Ok(s)
    }
    pub fn add(&mut self, idx: usize) -> usize {
        if let Some(i) = self.cols.iter().position(|&i| i == idx) {
            return i;
        }
        self.cols.push(idx);
        self.cols.len() - 1
    }
    fn compile(&mut self, p: &'a Predicate, push: bool) -> Result<Test<'a>> {
        Ok(match p {
            Predicate::And(xs) => Test::And(
                xs.iter()
                    .map(|x| self.compile(x, push))
                    .collect::<Result<_>>()?,
            ),
            Predicate::Or(xs) => Test::Or(
                xs.iter()
                    .map(|x| self.compile(x, false))
                    .collect::<Result<_>>()?,
            ),
            Predicate::Compare(col, op, value) => {
                let idx = self.view.lookup(col).ok();
                if push {
                    if let Value::Time(t) = value {
                        let f = &mut self.filter;
                        match op.as_str() {
                            "=" => {
                                f.start = f.start.max(*t);
                                f.end = f.end.min(*t)
                            }
                            ">" => f.start = f.start.max(t.saturating_add(1)),
                            "<" => f.end = f.end.min(t.saturating_sub(1)),
                            ">=" => f.start = f.start.max(*t),
                            "<=" => f.end = f.end.min(*t),
                            _ => (),
                        }
                    } else if op == "="
                        && let Some(i) = idx
                        && self.view.tags.iter().any(|m| m.idx == i)
                        && let Value::Text(tag) = value
                        && !tag.is_empty()
                    {
                        self.filter.tags.insert(i, tag.clone());
                    }
                }
                Test::Compare(idx.map(|i| self.add(i)), op, value)
            }
            Predicate::Match(col, re, positive) => {
                let idx = self.view.lookup(col).ok();
                if push
                    && let Some(i) = idx
                    && self.view.tags.iter().any(|m| m.idx == i)
                {
                    self.filter.patterns.push((i, re.clone(), *positive));
                }
                Test::Match(idx.map(|i| self.add(i)), re, *positive)
            }
        })
    }
    pub fn accept(&self, r: &Row) -> bool {
        matches!(r[0],Value::Time(t) if t>=self.filter.start && t<=self.filter.end)
            && self.test.accept(r)
    }
}
