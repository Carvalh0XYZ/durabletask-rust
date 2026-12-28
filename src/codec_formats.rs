//! Opt-in formats for Python payloads that cannot be represented by a JSON tree.
//!
//! Use [crate::python_codec] directly for ordinary records. [encode_graph] also
//! supports shared references, custom conversion hooks, UTF-16 object keys and
//! Python's non-standard float tokens. It does not change the strict JSON decoder.
//! [Handlers] retains Rust handler types across lookup by name or operation.

use crate::{
    converter_types::{Converter, Handler, Inbound, Payload},
    python_codec::to_json,
    wire::ActivityRequest,
};
use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    any::TypeId,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

/// Dynamic object fields. The SDK decoder removes legacy auto-object markers.
pub type Namespace = BTreeMap<String, Value>;

/// Reconsider a raw field with the active policy. Already typed fields are moved intact.
pub fn restore<T: Payload>(converter: &Converter<'_>, input: Inbound<T>) -> Inbound<T> {
    match input {
        Inbound::Raw(value) => converter.coerce(value),
        typed => typed,
    }
}

/// Supported scalar members of a set with no specific element type.
/// Booleans and floats are excluded to avoid conflating Python numeric equality
/// with Rust enum ordering. Unsupported arrays fall back to raw JSON.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    /// Signed integer member.
    Integer(i64),
    /// Unicode string member.
    Text(String),
    /// Python None.
    Null,
}
impl Payload for Scalar {
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
}

/// Object name before set normalization.
#[derive(Clone, Copy)]
pub enum Name<'a> {
    /// Unicode scalar string.
    Text(&'a str),
    /// Each code unit represents a Python code point, including surrogate literals.
    Units(&'a [u16]),
    /// Numeric dictionary key.
    Integer(i64),
}

impl Name<'_> {
    fn points(self) -> Vec<u32> {
        match self {
            Self::Text(s) => s.chars().map(u32::from).collect(),
            Self::Units(s) => s.iter().copied().map(u32::from).collect(),
            Self::Integer(n) => n.to_string().chars().map(u32::from).collect(),
        }
    }

    fn normalized(self) -> Vec<u32> {
        match self {
            Self::Units(s) => char::decode_utf16(s.iter().copied())
                .map(|c| c.map_or_else(|e| u32::from(e.unpaired_surrogate()), u32::from))
                .collect(),
            _ => self.points(),
        }
    }
}

fn quoted(points: &[u32]) -> Result<String> {
    quote_points(points.iter().copied(), to_json)
}

pub(crate) fn quote_points(
    points: impl IntoIterator<Item = u32>,
    encode: impl Fn(&str) -> Result<String>,
) -> Result<String> {
    let mut out = String::from("\"");
    let mut fragment = String::new();
    let flush = |out: &mut String, fragment: &mut String| -> Result<()> {
        if !fragment.is_empty() {
            let json = encode(fragment)?;
            out.push_str(&json[1..json.len() - 1]);
            fragment.clear();
        }
        Ok(())
    };
    for point in points {
        if let Some(ch) = char::from_u32(point) {
            fragment.push(ch);
        } else {
            flush(&mut out, &mut fragment)?;
            write!(out, "\\u{point:04x}")?;
        }
    }
    flush(&mut out, &mut fragment)?;
    out.push('"');
    Ok(out)
}

/// One graph entry. Child indices refer to the same slice passed to [encode_graph].
pub enum Node<'a> {
    /// Standard JSON subtree. Use Object for ordered fields or non-string names.
    Json(Value),
    /// NaN, positive infinity or negative infinity.
    NonFinite(f64),
    /// Ordered list or tuple.
    List(Vec<usize>),
    /// Distinct members supplied by the caller. Equal encodings are retained.
    Set(Vec<usize>),
    /// Fields in insertion order outside sets.
    Object(Vec<(Name<'a>, usize)>),
    /// Custom encoder returning the index of its representation.
    Hook(&'a dyn Fn() -> Result<usize>),
}

impl<'a> Node<'a> {
    /// Apply a custom conversion only when Python's JSON encoder would invoke
    /// its fallback. Native scalars, sequences and mappings bypass that hook.
    #[must_use]
    pub fn with_hook(self, convert: &'a dyn Fn() -> Result<usize>) -> Self {
        match self {
            Self::Set(_) | Self::Hook(_) => Self::Hook(convert),
            native => native,
        }
    }
}

/// Encode a graph in Python wire order, sorting only set subtrees.
///
/// # Errors
/// Rejects missing indices, cycles, nesting beyond 128 nodes, incomparable
/// dictionary keys inside sets, invalid nonfinite tokens and hook errors.
pub fn encode_graph(nodes: &[Node<'_>], root: usize) -> Result<String> {
    Encoder {
        nodes,
        path: BTreeSet::new(),
    }
    .encode(root, false)
}

struct Encoder<'a> {
    nodes: &'a [Node<'a>],
    path: BTreeSet<usize>,
}

impl Encoder<'_> {
    fn encode(&mut self, index: usize, canonical: bool) -> Result<String> {
        ensure!(self.path.len() < 128, "payload nesting exceeds 128 nodes");
        ensure!(self.path.insert(index), "Circular reference detected");
        let node = self.nodes.get(index).context("missing payload node")?;
        let text = match node {
            Node::Json(value) if canonical => {
                let mut sorted = value.clone();
                sorted.sort_all_objects();
                to_json(&sorted)?
            }
            Node::Json(value) => to_json(value)?,
            Node::NonFinite(n) => {
                ensure!(!n.is_finite(), "expected a nonfinite number");
                if n.is_nan() {
                    "NaN"
                } else if n.is_sign_negative() {
                    "-Infinity"
                } else {
                    "Infinity"
                }
                .to_owned()
            }
            Node::Hook(convert) => self.encode(convert()?, canonical)?,
            Node::Object(fields) => self.object(fields, canonical)?,
            Node::List(items) => self.array(items, canonical, false)?,
            Node::Set(items) => self
                .array(items, true, true)
                .context("Cannot deterministically serialize set")?,
        };
        self.path.remove(&index);
        Ok(text)
    }

    fn array(&mut self, items: &[usize], canonical: bool, set: bool) -> Result<String> {
        let mut encoded = items
            .iter()
            .map(|&i| self.encode(i, canonical))
            .collect::<Result<Vec<_>>>()?;
        // Each member's output doubles as its sort key. No second hook or JSON parse.
        if set && encoded.len() > 1 {
            encoded.sort_unstable();
        }
        Ok(format!("[{}]", encoded.join(", ")))
    }

    fn object(&mut self, fields: &[(Name<'_>, usize)], canonical: bool) -> Result<String> {
        let mut output = Vec::with_capacity(fields.len());
        if canonical {
            let numeric = fields
                .iter()
                .filter(|(k, _)| matches!(k, Name::Integer(_)))
                .count();
            ensure!(
                numeric == 0 || numeric == fields.len(),
                "incomparable dictionary keys"
            );
            let mut sorted = fields.to_owned();
            if numeric == 0 {
                sorted.sort_by_cached_key(|(k, _)| k.points());
            } else {
                sorted.sort_by_key(|(k, _)| {
                    if let Name::Integer(n) = k {
                        *n
                    } else {
                        unreachable!()
                    }
                });
            }
            // Sort original Python keys before collapsing equivalent names.
            let mut normalized = BTreeMap::new();
            for (key, i) in sorted {
                normalized.insert(key.normalized(), self.encode(i, true)?);
            }
            for (key, text) in normalized {
                output.push(format!("{}: {text}", quoted(&key)?));
            }
        } else {
            for &(key, i) in fields {
                output.push(format!(
                    "{}: {}",
                    quoted(&key.points())?,
                    self.encode(i, false)?
                ));
            }
        }
        Ok(format!("{{{}}}", output.join(", ")))
    }
}

trait Dispatch {
    fn input(&self, c: &Converter<'_>) -> Option<TypeId>;
    fn output(&self, c: &Converter<'_>) -> Option<TypeId>;
    fn execute(&self, c: &Converter<'_>, request: &ActivityRequest) -> Result<Option<String>>;
}

impl<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O>> Dispatch for Handler<I, O, F> {
    fn input(&self, c: &Converter<'_>) -> Option<TypeId> {
        self.input_type(c)
    }
    fn output(&self, c: &Converter<'_>) -> Option<TypeId> {
        self.output_type(c)
    }
    fn execute(&self, c: &Converter<'_>, request: &ActivityRequest) -> Result<Option<String>> {
        Handler::execute(self, c, request)
    }
}

/// Named handlers with an optional fallback for function-style operations.
/// Names are the only keys. Each lookup applies the caller's current converter.
#[derive(Default)]
pub struct Handlers<'a> {
    named: BTreeMap<String, Box<dyn Dispatch + 'a>>,
    fallback: Option<Box<dyn Dispatch + 'a>>,
}
impl<'a> Handlers<'a> {
    /// Bind a handler for every operation without an explicit override.
    pub fn for_all<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O> + 'a>(
        handler: Handler<I, O, F>,
    ) -> Self {
        Self {
            fallback: Some(Box::new(handler)),
            ..Self::default()
        }
    }
    /// Register an activity or operation by its exact name.
    ///
    /// # Errors
    /// Rejects empty or duplicate names without replacing an existing handler.
    pub fn register<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O> + 'a>(
        &mut self,
        name: &str,
        handler: Handler<I, O, F>,
    ) -> Result<()> {
        ensure!(
            !name.is_empty() && !self.named.contains_key(name),
            "invalid or duplicate handler name {name:?}"
        );
        self.named.insert(name.into(), Box::new(handler));
        Ok(())
    }
    fn lookup(&self, name: &str) -> Option<&(dyn Dispatch + 'a)> {
        self.named
            .get(name)
            .map(Box::as_ref)
            .or(self.fallback.as_deref())
    }
    /// Discover an eligible input type, if the name resolves.
    #[must_use]
    pub fn input_type(&self, name: &str, c: &Converter<'_>) -> Option<TypeId> {
        self.lookup(name)?.input(c)
    }
    /// Discover an eligible result type, if the name resolves.
    #[must_use]
    pub fn output_type(&self, name: &str, c: &Converter<'_>) -> Option<TypeId> {
        self.lookup(name)?.output(c)
    }
    /// Dispatch using the request name and the same policy as discovery.
    ///
    /// # Errors
    /// Returns unknown names, conversion failures and handler errors.
    pub fn execute(&self, c: &Converter<'_>, request: &ActivityRequest) -> Result<Option<String>> {
        self.lookup(&request.name)
            .with_context(|| format!("unknown handler {}", request.name))?
            .execute(c, request)
    }
}
