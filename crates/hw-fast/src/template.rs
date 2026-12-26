#![forbid(unsafe_code)]

//! Lightweight XML parser for MOEX ASTS (`FIX50SP2-*.xml`) and SPECTRA (`spectra-9.0-*.xml`)
//! FAST 1.1 template packs — zero external XML dependencies.

use ahash::RandomState;
use hashbrown::HashMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TemplateError {
    #[error("malformed template XML: {0}")]
    Malformed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FastFieldType {
    UInt32,
    Int32,
    UInt64,
    Int64,
    Decimal,
    AsciiString,
    Utf8String,
    ByteVector,
    Sequence(Vec<FastFieldDef>),
    Group(Vec<FastFieldDef>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FastOperator {
    None,
    Constant(String),
    Default(Option<String>),
    Copy(Option<String>),
    Increment(Option<i64>),
    Delta(Option<String>),
    Tail(Option<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FastFieldDef {
    pub name: String,
    pub id: u32,
    pub field_type: FastFieldType,
    pub optional: bool,
    pub operator: FastOperator,
    /// Optional separate exponent/mantissa operators for `<decimal>`.
    pub exp_operator: Option<FastOperator>,
    pub mant_operator: Option<FastOperator>,
}

#[derive(Debug, Clone)]
pub struct FastTemplate {
    pub id: u32,
    pub name: String,
    pub fields: Vec<FastFieldDef>,
}

#[derive(Debug, Default)]
pub struct TemplateRegistry {
    by_id: HashMap<u32, FastTemplate, RandomState>,
}

impl TemplateRegistry {
    pub fn insert(&mut self, tpl: FastTemplate) {
        self.by_id.insert(tpl.id, tpl);
    }

    #[inline]
    pub fn get(&self, id: u32) -> Option<&FastTemplate> {
        self.by_id.get(&id)
    }

    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// Deepest nesting of groups and sequences in a template.
pub(crate) const MAX_NESTING: usize = 16;

/// Parse a MOEX FAST 1.1 `<templates>...</templates>` XML document into a `TemplateRegistry`.
pub fn parse_templates_xml(xml: &str) -> Result<TemplateRegistry, TemplateError> {
    let mut reg = TemplateRegistry::default();
    let mut rest = xml;

    while let Some((_, after)) = rest.split_once("<template ") {
        let (open_tag, after_open) = after
            .split_once('>')
            .ok_or_else(|| TemplateError::Malformed("unclosed <template> tag".into()))?;
        let id: u32 = attr(open_tag, "id")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let name = attr(open_tag, "name").unwrap_or_default().to_string();

        let (inner, after_close) = after_open
            .split_once("</template>")
            .ok_or_else(|| TemplateError::Malformed(format!("missing </template> for {name}")))?;
        if id > 0 {
            let fields = parse_field_list(inner, 0)?;
            reg.insert(FastTemplate { id, name, fields });
        }
        rest = after_close;
    }
    Ok(reg)
}

/// `depth` counts the groups and sequences around these fields.
fn parse_field_list(xml: &str, depth: usize) -> Result<Vec<FastFieldDef>, TemplateError> {
    if depth > MAX_NESTING {
        let limit = format!("fields are nested more than {MAX_NESTING} deep");
        return Err(TemplateError::Malformed(limit));
    }
    let mut fields = Vec::new();
    let mut rest = xml;

    while let Some((_, after_lt)) = rest.split_once('<') {
        // Skip comments `<!-- ... -->`, processing instructions `<? ... ?>` and closing tags.
        let skipped = if let Some(comment) = after_lt.strip_prefix("!--") {
            Some(comment.split_once("-->"))
        } else {
            after_lt
                .strip_prefix(['?', '/'])
                .map(|tag| tag.split_once('>'))
        };
        if let Some(end) = skipped {
            let Some((_, next)) = end else { break };
            rest = next;
            continue;
        }

        let Some((tag, after_tag)) = after_lt.split_once('>') else {
            break;
        };
        let tag_name = tag
            .split(|c: char| c.is_ascii_whitespace() || c == '/')
            .next()
            .unwrap_or("");
        let without_body = ("", after_tag);
        let (body, next) = if tag.ends_with('/') {
            without_body
        } else {
            split_at_close(after_tag, tag_name).unwrap_or(without_body)
        };
        rest = next;
        fields.extend(parse_field(tag_name, tag, body, depth)?);
    }
    Ok(fields)
}

/// The type of a field, with the fields inside it. `None` when the tag is no FAST field type.
fn parse_type(
    tag_name: &str,
    tag: &str,
    body: &str,
    depth: usize,
) -> Result<Option<FastFieldType>, TemplateError> {
    let parse_children = || parse_field_list(body, depth.saturating_add(1));
    Ok(Some(match tag_name {
        "uInt32" | "length" => FastFieldType::UInt32,
        "int32" => FastFieldType::Int32,
        "uInt64" => FastFieldType::UInt64,
        "int64" => FastFieldType::Int64,
        "decimal" => FastFieldType::Decimal,
        "string" if is_attr(tag, "charset", "unicode") => FastFieldType::Utf8String,
        "string" => FastFieldType::AsciiString,
        "byteVector" => FastFieldType::ByteVector,
        "sequence" => {
            let mut children = parse_children()?;
            // The length says whether an optional sequence is there. Templates do not repeat
            // the presence on it.
            if let Some(length) = children.first_mut() {
                length.optional |= is_optional(tag);
            }
            FastFieldType::Sequence(children)
        }
        "group" => FastFieldType::Group(parse_children()?),
        _ => return Ok(None),
    }))
}

fn is_attr(tag: &str, key: &str, value: &str) -> bool {
    attr(tag, key).is_some_and(|v| v.eq_ignore_ascii_case(value))
}

fn is_optional(tag: &str) -> bool {
    is_attr(tag, "presence", "optional")
}

/// One field from its opening tag and body. `None` when the tag is no FAST field type.
fn parse_field(
    tag_name: &str,
    tag: &str,
    body: &str,
    depth: usize,
) -> Result<Option<FastFieldDef>, TemplateError> {
    let Some(field_type) = parse_type(tag_name, tag, body, depth)? else {
        return Ok(None);
    };
    let (exp_operator, mant_operator) = if field_type == FastFieldType::Decimal {
        (
            extract_child_operator(body, "exponent"),
            extract_child_operator(body, "mantissa"),
        )
    } else {
        (None, None)
    };
    let has_children = exp_operator.is_some()
        || mant_operator.is_some()
        || matches!(
            field_type,
            FastFieldType::Sequence(_) | FastFieldType::Group(_)
        );
    let name = attr(tag, "name").unwrap_or_default().to_string();
    let operator = if has_children {
        FastOperator::None
    } else {
        parse_operator(body)
    };
    // Both parts of a decimal are integers.
    let is_wrong_part = [&exp_operator, &mant_operator]
        .into_iter()
        .flatten()
        .any(|part| !is_applicable(part, &FastFieldType::Int64));
    if is_wrong_part || !is_applicable(&operator, &field_type) {
        let message = format!("{name}: a <{tag_name}> cannot have this operator");
        return Err(TemplateError::Malformed(message));
    }

    Ok(Some(FastFieldDef {
        name,
        id: attr(tag, "id").and_then(|v| v.parse().ok()).unwrap_or(0),
        field_type,
        optional: is_optional(tag),
        operator,
        exp_operator,
        mant_operator,
    }))
}

/// Whether FAST 1.1 defines the operator for this type. The bytes of a field with another one
/// would have no meaning.
fn is_applicable(operator: &FastOperator, field_type: &FastFieldType) -> bool {
    match operator {
        FastOperator::Tail(_) => matches!(
            field_type,
            FastFieldType::AsciiString | FastFieldType::Utf8String | FastFieldType::ByteVector
        ),
        FastOperator::Increment(_) => matches!(
            field_type,
            FastFieldType::UInt32
                | FastFieldType::Int32
                | FastFieldType::UInt64
                | FastFieldType::Int64
        ),
        FastOperator::None
        | FastOperator::Constant(_)
        | FastOperator::Default(_)
        | FastOperator::Copy(_)
        | FastOperator::Delta(_) => true,
    }
}

fn extract_child_operator(body: &str, child_tag: &str) -> Option<FastOperator> {
    let (_, after) = body.split_once(&format!("<{child_tag}"))?;
    let (tag, inner) = after.split_once('>')?;
    if tag.ends_with('/') {
        return Some(FastOperator::None);
    }
    let (operator, _) = inner.split_once(&format!("</{child_tag}>"))?;
    Some(parse_operator(operator))
}

/// Builds an operator from its `value` attribute.
type MakeOperator = fn(Option<String>) -> FastOperator;

const OPERATORS: [(&str, MakeOperator); 6] = [
    ("<constant", |v| {
        FastOperator::Constant(v.unwrap_or_default())
    }),
    ("<default", FastOperator::Default),
    ("<copy", FastOperator::Copy),
    ("<increment", |v| {
        FastOperator::Increment(v.and_then(|s| s.parse().ok()))
    }),
    ("<delta", FastOperator::Delta),
    ("<tail", FastOperator::Tail),
];

fn parse_operator(body: &str) -> FastOperator {
    OPERATORS
        .iter()
        .find_map(|(tag, make)| {
            let (_, after) = body.split_once(tag)?;
            let (attrs, _) = after.split_once('>')?;
            Some(make(attr(attrs, "value").map(str::to_string)))
        })
        .unwrap_or(FastOperator::None)
}

/// Split the text after an opening tag at its closing tag: the body, and what follows the
/// closing tag. Nested tags of the same name are skipped.
fn split_at_close<'a>(xml: &'a str, tag_name: &str) -> Option<(&'a str, &'a str)> {
    let open = format!("<{tag_name}");
    let close = format!("</{tag_name}>");
    let mut depth = 1usize;
    let mut rest = xml;
    loop {
        let (before_close, after_close) = rest.split_once(&close)?;
        if before_close.contains(&open) {
            let (_, after_open) = rest.split_once(&open)?;
            rest = after_open;
            // `<foo` may also be the start of `<foobar`.
            if after_open.starts_with(|c: char| c.is_ascii_whitespace() || c == '>' || c == '/') {
                let (attrs, next) = after_open.split_once('>')?;
                if !attrs.ends_with('/') {
                    depth = depth.saturating_add(1);
                }
                rest = next;
            }
            continue;
        }
        depth = depth.saturating_sub(1);
        if depth == 0 {
            let tail = close.len().saturating_add(after_close.len());
            return Some((xml.get(..xml.len().checked_sub(tail)?)?, after_close));
        }
        rest = after_close;
    }
}

fn attr<'a>(tag: &'a str, key: &str) -> Option<&'a str> {
    let (_, value) = tag.split_once(&format!("{key}=\""))?;
    Some(value.split_once('"')?.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_FAST_XML: &str = r#"
<templates xmlns="http://www.fixprotocol.org/ns/fast/td/1.1">
  <template name="IncrementalRefresh" id="101">
    <string name="MessageType" id="35"><constant value="X"/></string>
    <uInt32 name="MsgSeqNum" id="34"/>
    <uInt64 name="SendingTime" id="52"/>
    <sequence name="MDEntries">
      <length name="NoMDEntries" id="268"/>
      <uInt32 name="MDUpdateAction" id="279"/>
      <decimal name="MDEntryPx" id="270" presence="optional">
        <exponent><default value="-2"/></exponent>
        <mantissa><delta/></mantissa>
      </decimal>
      <int64 name="MDEntrySize" id="271" presence="optional"><delta/></int64>
    </sequence>
  </template>
  <template name="Heartbeat" id="102">
    <string name="MessageType" id="35"><constant value="0"/></string>
    <uInt32 name="MsgSeqNum" id="34"/>
  </template>
</templates>
"#;

    #[test]
    fn parses_standard_fast_1_1_xml_templates() {
        let reg = parse_templates_xml(SAMPLE_FAST_XML).expect("parse sample FAST 1.1 XML");
        assert_eq!(reg.len(), 2);
        let inc = reg.get(101).expect("template 101");
        assert_eq!(inc.name, "IncrementalRefresh");
        assert!(!inc.fields.is_empty());
        let hb = reg.get(102).expect("template 102");
        assert_eq!(hb.name, "Heartbeat");

        // Optional: allow downstream/private CI to test against external venue XMLs via env var.
        if let Ok(path) = std::env::var("HW_FAST_TEMPLATE_XML") {
            let raw = std::fs::read_to_string(&path).expect("read HW_FAST_TEMPLATE_XML");
            let ext = parse_templates_xml(&raw).expect("parse external FAST XML");
            assert!(!ext.is_empty(), "expected at least 1 template in {path}");
        }
    }
}
