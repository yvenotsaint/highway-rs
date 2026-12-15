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

/// Parse a MOEX FAST 1.1 `<templates>...</templates>` XML document into a `TemplateRegistry`.
pub fn parse_templates_xml(xml: &str) -> Result<TemplateRegistry, TemplateError> {
    let mut reg = TemplateRegistry::default();
    let mut cursor = 0usize;
    let bytes = xml.as_bytes();

    while let Some(pos) = find_tag(bytes, cursor, b"<template ") {
        let end_open = find_byte(bytes, pos, b'>')
            .ok_or_else(|| TemplateError::Malformed("unclosed <template> tag".into()))?;
        let open_tag = &xml[pos..=end_open];
        let id: u32 = attr(open_tag, "id")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let name = attr(open_tag, "name").unwrap_or_default().to_string();

        let close_pos = find_tag(bytes, end_open + 1, b"</template>")
            .ok_or_else(|| TemplateError::Malformed(format!("missing </template> for {name}")))?;
        let inner = &xml[end_open + 1..close_pos];
        let fields = parse_field_list(inner);
        if id > 0 {
            reg.insert(FastTemplate { id, name, fields });
        }
        cursor = close_pos + "</template>".len();
    }
    Ok(reg)
}

fn parse_field_list(xml: &str) -> Vec<FastFieldDef> {
    let mut fields = Vec::new();
    let bytes = xml.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let Some(lt) = find_byte(bytes, i, b'<') else {
            break;
        };
        // Skip comments `<!-- ... -->` and processing instructions `<? ... ?>`.
        if bytes[lt..].starts_with(b"<!--") {
            if let Some(end) = find_tag(bytes, lt + 4, b"-->") {
                i = end + 3;
                continue;
            }
            break;
        }
        if bytes[lt..].starts_with(b"<?") || bytes[lt..].starts_with(b"</") {
            if let Some(gt) = find_byte(bytes, lt + 2, b'>') {
                i = gt + 1;
                continue;
            }
            break;
        }

        let Some(gt) = find_byte(bytes, lt + 1, b'>') else {
            break;
        };
        let self_closing = bytes[gt.saturating_sub(1)] == b'/';
        let tag_slice = &xml[lt + 1..gt];
        let tag_name = tag_slice
            .split(|c: char| c.is_ascii_whitespace() || c == '/')
            .next()
            .unwrap_or("");

        // Find matching closing tag if not self-closing.
        let (body, next_i) = if self_closing {
            ("", gt + 1)
        } else if let Some((body_end, after_close)) = find_matching_close(xml, gt + 1, tag_name) {
            (&xml[gt + 1..body_end], after_close)
        } else {
            ("", gt + 1)
        };
        i = next_i;

        let name = attr(tag_slice, "name").unwrap_or_default().to_string();
        let id = attr(tag_slice, "id")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let optional = attr(tag_slice, "presence")
            .map(|p| p.eq_ignore_ascii_case("optional"))
            .unwrap_or(false);

        let ftype = match tag_name {
            "uInt32" | "length" => FastFieldType::UInt32,
            "int32" => FastFieldType::Int32,
            "uInt64" => FastFieldType::UInt64,
            "int64" => FastFieldType::Int64,
            "decimal" => FastFieldType::Decimal,
            "string" => {
                if attr(tag_slice, "charset").is_some_and(|c| c.eq_ignore_ascii_case("unicode")) {
                    FastFieldType::Utf8String
                } else {
                    FastFieldType::AsciiString
                }
            }
            "byteVector" => FastFieldType::ByteVector,
            "sequence" => FastFieldType::Sequence(parse_field_list(body)),
            "group" => FastFieldType::Group(parse_field_list(body)),
            _ => continue,
        };

        let (operator, exp_operator, mant_operator) = if ftype == FastFieldType::Decimal {
            let exp = extract_child_operator(body, "exponent");
            let mant = extract_child_operator(body, "mantissa");
            let top = if exp.is_none() && mant.is_none() {
                parse_operator(body)
            } else {
                FastOperator::None
            };
            (top, exp, mant)
        } else if matches!(ftype, FastFieldType::Sequence(_) | FastFieldType::Group(_)) {
            (FastOperator::None, None, None)
        } else {
            (parse_operator(body), None, None)
        };

        fields.push(FastFieldDef {
            name,
            id,
            field_type: ftype,
            optional,
            operator,
            exp_operator,
            mant_operator,
        });
    }
    fields
}

fn extract_child_operator(body: &str, child_tag: &str) -> Option<FastOperator> {
    let needle = format!("<{child_tag}");
    let start = body.find(&needle)?;
    let gt = body[start..].find('>')? + start;
    if body.as_bytes()[gt.saturating_sub(1)] == b'/' {
        return Some(FastOperator::None);
    }
    let close = format!("</{child_tag}>");
    let end = body[gt + 1..].find(&close)? + gt + 1;
    Some(parse_operator(&body[gt + 1..end]))
}

fn parse_operator(body: &str) -> FastOperator {
    for (tag, kind) in [
        ("<constant", "constant"),
        ("<default", "default"),
        ("<copy", "copy"),
        ("<increment", "increment"),
        ("<delta", "delta"),
        ("<tail", "tail"),
    ] {
        if let Some(pos) = body.find(tag) {
            if let Some(gt) = body[pos..].find('>') {
                let slice = &body[pos..pos + gt];
                let val = attr(slice, "value").map(str::to_string);
                return match kind {
                    "constant" => FastOperator::Constant(val.unwrap_or_default()),
                    "default" => FastOperator::Default(val),
                    "copy" => FastOperator::Copy(val),
                    "increment" => FastOperator::Increment(val.and_then(|s| s.parse().ok())),
                    "delta" => FastOperator::Delta(val),
                    "tail" => FastOperator::Tail(val),
                    _ => FastOperator::None,
                };
            }
        }
    }
    FastOperator::None
}

fn find_matching_close(xml: &str, start: usize, tag_name: &str) -> Option<(usize, usize)> {
    let open_pat = format!("<{tag_name}");
    let close_pat = format!("</{tag_name}>");
    let mut depth = 1usize;
    let mut i = start;
    while i < xml.len() {
        let next_close = xml[i..].find(&close_pat).map(|p| i + p)?;
        let next_open = xml[i..next_close].find(&open_pat).map(|p| i + p);
        if let Some(op) = next_open {
            // Confirm it's a real opening tag (followed by whitespace or `>` or `/`) and not self-closing.
            let after = op + open_pat.len();
            let valid_delim = xml
                .as_bytes()
                .get(after)
                .is_some_and(|&b| b.is_ascii_whitespace() || b == b'>' || b == b'/');
            if valid_delim {
                if let Some(gt) = xml[op..].find('>') {
                    let is_self = xml.as_bytes()[op + gt - 1] == b'/';
                    if !is_self {
                        depth += 1;
                    }
                    i = op + gt + 1;
                    continue;
                }
            }
            i = after;
            continue;
        }
        depth -= 1;
        if depth == 0 {
            return Some((next_close, next_close + close_pat.len()));
        }
        i = next_close + close_pat.len();
    }
    None
}

fn attr<'a>(tag: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}=\"");
    let pos = tag.find(&needle)?;
    let rest = &tag[pos + needle.len()..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

fn find_byte(bytes: &[u8], start: usize, target: u8) -> Option<usize> {
    bytes[start..]
        .iter()
        .position(|&b| b == target)
        .map(|p| start + p)
}

fn find_tag(bytes: &[u8], start: usize, pat: &[u8]) -> Option<usize> {
    bytes[start..]
        .windows(pat.len())
        .position(|w| w == pat)
        .map(|p| start + p)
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
