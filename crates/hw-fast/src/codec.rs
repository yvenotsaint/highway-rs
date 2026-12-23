#![forbid(unsafe_code)]

//! FAST 1.1 stop-bit / PMAP / decimal wire decoder + MOEX 4-byte UDP preamble reader.

use std::str::FromStr;

use ahash::RandomState;
use hashbrown::HashMap;
use thiserror::Error;

use crate::template::{FastFieldDef, FastFieldType, FastOperator, TemplateRegistry};

#[derive(Debug, Error)]
pub enum FastError {
    /// The buffer ends before the message does. Also returned for a decimal exponent that
    /// does not fit `i8`, which no valid message contains.
    #[error("truncated FAST buffer")]
    Truncated,
    #[error("unknown template id {0}")]
    UnknownTemplate(u32),
    #[error("invalid UTF-8/ASCII string")]
    InvalidString,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FastValue {
    UInt(u64),
    Int(i64),
    /// Scaled decimal: `mantissa * 10^exponent`.
    Decimal { mantissa: i64, exponent: i8 },
    Str(String),
    Bytes(Vec<u8>),
    Sequence(Vec<DecodedFastMsg>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedFastMsg {
    pub template_id: u32,
    pub template_name: String,
    pub fields: HashMap<String, FastValue, RandomState>,
}

impl DecodedFastMsg {
    pub fn get_str(&self, name: &str) -> Option<&str> {
        match self.fields.get(name)? {
            FastValue::Str(s) => Some(s.as_str()),
            FastValue::UInt(_)
            | FastValue::Int(_)
            | FastValue::Decimal { .. }
            | FastValue::Bytes(_)
            | FastValue::Sequence(_) => None,
        }
    }

    pub fn get_uint(&self, name: &str) -> Option<u64> {
        match self.fields.get(name)? {
            FastValue::UInt(v) => Some(*v),
            FastValue::Int(v) => u64::try_from(*v).ok(),
            FastValue::Decimal { .. }
            | FastValue::Str(_)
            | FastValue::Bytes(_)
            | FastValue::Sequence(_) => None,
        }
    }

    pub fn get_int(&self, name: &str) -> Option<i64> {
        match self.fields.get(name)? {
            FastValue::Int(v) => Some(*v),
            FastValue::UInt(v) => i64::try_from(*v).ok(),
            FastValue::Decimal { .. }
            | FastValue::Str(_)
            | FastValue::Bytes(_)
            | FastValue::Sequence(_) => None,
        }
    }

    pub fn get_decimal(&self, name: &str) -> Option<(i64, i8)> {
        match self.fields.get(name)? {
            FastValue::Decimal { mantissa, exponent } => Some((*mantissa, *exponent)),
            FastValue::Int(v) => Some((*v, 0)),
            FastValue::UInt(v) => Some((i64::try_from(*v).ok()?, 0)),
            FastValue::Str(_)
            | FastValue::Bytes(_)
            | FastValue::Sequence(_) => None,
        }
    }

    /// Convert a FAST `(mantissa, exponent)` decimal to Highway's `decimals`-scaled `i64`.
    pub fn get_scaled_px(&self, name: &str, target_decimals: u8) -> Option<i64> {
        let (mant, exp) = self.get_decimal(name)?;
        let shift = i16::from(target_decimals).saturating_add(i16::from(exp));
        // `pow10` stops at 12.
        let scale = hw_types::pow10(u8::try_from(shift.unsigned_abs()).unwrap_or(u8::MAX));
        if shift >= 0 {
            mant.checked_mul(scale)
        } else {
            mant.checked_div(scale)
        }
    }

    pub fn get_sequence(&self, name: &str) -> Option<&[DecodedFastMsg]> {
        match self.fields.get(name)? {
            FastValue::Sequence(s) => Some(s.as_slice()),
            FastValue::UInt(_)
            | FastValue::Int(_)
            | FastValue::Decimal { .. }
            | FastValue::Str(_)
            | FastValue::Bytes(_) => None,
        }
    }
}

/// MOEX FAST UDP packets start with a 4-byte little-endian `MsgSeqNum`.
#[inline]
pub fn decode_moex_preamble(packet: &[u8]) -> Result<(u32, &[u8]), FastError> {
    let (seq, body) = packet.split_first_chunk().ok_or(FastError::Truncated)?;
    Ok((u32::from_le_bytes(*seq), body))
}

/// Decode a FAST 1.1 stop-bit-encoded unsigned integer. Returns `(value, bytes_consumed)`.
#[inline]
pub fn decode_unsigned_stop_bit(buf: &[u8]) -> Result<(u64, usize), FastError> {
    let mut val = 0u64;
    for (consumed, &b) in (1..).zip(buf) {
        val = (val << 7) | u64::from(b & 0x7F);
        if (b & 0x80) != 0 {
            return Ok((val, consumed));
        }
    }
    Err(FastError::Truncated)
}

/// Decode a FAST 1.1 stop-bit-encoded signed integer (two's complement sign-extended).
#[inline]
pub fn decode_signed_stop_bit(buf: &[u8]) -> Result<(i64, usize), FastError> {
    let first = buf.first().ok_or(FastError::Truncated)?;
    let negative = (first & 0x40) != 0;
    let mut val: i64 = if negative { -1 } else { 0 };
    for (consumed, &b) in (1..).zip(buf) {
        val = (val << 7) | i64::from(b & 0x7F);
        if (b & 0x80) != 0 {
            return Ok((val, consumed));
        }
    }
    Err(FastError::Truncated)
}

/// Decode a FAST 1.1 Presence Map (PMAP) into up to 64 bits (MSB first).
#[inline]
pub fn decode_pmap(buf: &[u8]) -> Result<(u64, usize, usize), FastError> {
    let mut bits = 0u64;
    let mut bit_count = 0usize;
    for (consumed, &b) in (1..).zip(buf) {
        bits = (bits << 7) | u64::from(b & 0x7F);
        bit_count = bit_count.saturating_add(7);
        if (b & 0x80) != 0 {
            return Ok((bits, bit_count, consumed));
        }
    }
    Err(FastError::Truncated)
}

/// The part of a datagram that is not decoded yet.
struct Input<'a> {
    rest: &'a [u8],
}

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], FastError> {
        let (taken, rest) = self
            .rest
            .split_at_checked(len)
            .ok_or(FastError::Truncated)?;
        self.rest = rest;
        Ok(taken)
    }

    /// Bytes up to and including the first one with the stop bit.
    fn take_to_stop_bit(&mut self) -> Result<&'a [u8], FastError> {
        let before = self.rest.iter().position(|b| b & 0x80 != 0);
        self.take(before.ok_or(FastError::Truncated)?.saturating_add(1))
    }

    fn unsigned(&mut self) -> Result<u64, FastError> {
        let (value, consumed) = decode_unsigned_stop_bit(self.rest)?;
        self.take(consumed)?;
        Ok(value)
    }

    fn signed(&mut self) -> Result<i64, FastError> {
        let (value, consumed) = decode_signed_stop_bit(self.rest)?;
        self.take(consumed)?;
        Ok(value)
    }

    /// An unsigned integer. An optional one is sent as `value + 1`, and 0 means absent.
    fn nullable_unsigned(&mut self, optional: bool) -> Result<Option<u64>, FastError> {
        let value = self.unsigned()?;
        Ok(if optional {
            value.checked_sub(1)
        } else {
            Some(value)
        })
    }

    /// A signed integer. An optional one is sent as `value + 1` unless it is negative, and
    /// 0 means absent.
    fn nullable_signed(&mut self, optional: bool) -> Result<Option<i64>, FastError> {
        let value = self.signed()?;
        Ok(match value {
            0 if optional => None,
            1.. if optional => value.checked_sub(1),
            _ => Some(value),
        })
    }

    fn ascii(&mut self, optional: bool) -> Result<Option<String>, FastError> {
        let bytes = self.take_to_stop_bit()?;
        if optional && bytes == [0x80] {
            return Ok(None);
        }
        let mut text = Vec::with_capacity(bytes.len());
        text.extend(bytes.iter().map(|b| b & 0x7F).filter(|&ch| ch != 0));
        String::from_utf8(text)
            .map(Some)
            .map_err(|_| FastError::InvalidString)
    }

    fn pmap(&mut self) -> Result<PmapReader<'a>, FastError> {
        Ok(PmapReader {
            bytes: self.take_to_stop_bit()?,
            mask: PmapReader::FIRST_BIT,
        })
    }
}

/// Reads a presence map bit by bit, seven per byte. Bits past its end are 0.
struct PmapReader<'a> {
    bytes: &'a [u8],
    /// The next bit in the first of `bytes`.
    mask: u8,
}

impl PmapReader<'_> {
    const FIRST_BIT: u8 = 0x40;

    #[inline]
    fn next_bit(&mut self) -> bool {
        let Some((byte, rest)) = self.bytes.split_first() else {
            return false;
        };
        let is_set = byte & self.mask != 0;
        self.mask >>= 1;
        if self.mask == 0 {
            self.mask = Self::FIRST_BIT;
            self.bytes = rest;
        }
        is_set
    }
}

/// Stateful FAST 1.1 message decoder (call `reset()` at the start of every UDP datagram).
pub struct FastDecoder {
    registry: TemplateRegistry,
    prev_template: u32,
    prev: Dictionary,
}

impl FastDecoder {
    pub fn new(registry: TemplateRegistry) -> Self {
        Self {
            registry,
            prev_template: 0,
            prev: Dictionary::default(),
        }
    }

    #[inline]
    pub fn reset(&mut self) {
        self.prev_template = 0;
        self.prev.ints.clear();
        self.prev.strings.clear();
    }

    /// Decode one FAST message from `buf`, returning `(DecodedFastMsg, bytes_consumed)`.
    pub fn decode_message(&mut self, buf: &[u8]) -> Result<(DecodedFastMsg, usize), FastError> {
        let mut input = Input { rest: buf };
        let mut pmap = input.pmap()?;
        if pmap.next_bit() {
            // An id beyond `u32` is unknown too; the error has no room for its value.
            self.prev_template = u32::try_from(input.unsigned()?)
                .map_err(|_| FastError::UnknownTemplate(u32::MAX))?;
        }
        let tid = self.prev_template;
        let tpl = self
            .registry
            .get(tid)
            .ok_or(FastError::UnknownTemplate(tid))?;

        let mut msg = DecodedFastMsg {
            template_id: tpl.id,
            template_name: tpl.name.clone(),
            fields: HashMap::default(),
        };
        self.prev
            .decode_fields(&tpl.fields, &mut input, &mut pmap, &mut msg)?;
        Ok((msg, buf.len().saturating_sub(input.rest.len())))
    }
}

/// Previous field values, which the copy, increment and delta operators build on.
/// Unsigned values are stored with the same bits.
#[derive(Default)]
struct Dictionary {
    ints: HashMap<String, i64, RandomState>,
    strings: HashMap<String, String, RandomState>,
}

/// Replace the value under `name`. Copies the name only the first time.
fn remember<V>(values: &mut HashMap<String, V, RandomState>, name: &str, value: V) {
    if let Some(known) = values.get_mut(name) {
        *known = value;
    } else {
        values.insert(name.to_string(), value);
    }
}

fn parse_initial<T: FromStr>(text: Option<&String>) -> Option<T> {
    text.and_then(|s| s.parse().ok())
}

impl Dictionary {
    /// Calls itself for groups and sequences. Input cannot make it go deeper than the template,
    /// and `parse_templates_xml` limits that to `MAX_NESTING`.
    fn decode_fields(
        &mut self,
        fields: &[FastFieldDef],
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
        out: &mut DecodedFastMsg,
    ) -> Result<(), FastError> {
        for f in fields {
            if let FastFieldType::Group(sub_fields) = &f.field_type {
                // The fields of a group belong to the message around it.
                if !f.optional || pmap.next_bit() {
                    let mut group_pmap = input.pmap()?;
                    self.decode_fields(sub_fields, input, &mut group_pmap, out)?;
                }
            } else if let Some(value) = self.decode_value(f, input, pmap)? {
                out.fields.insert(f.name.clone(), value);
            } else {
                // Absent: the message has no such field.
            }
        }
        Ok(())
    }

    fn decode_value(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<FastValue>, FastError> {
        Ok(match &f.field_type {
            FastFieldType::UInt32 | FastFieldType::UInt64 => {
                self.decode_uint(f, input, pmap)?.map(FastValue::UInt)
            }
            FastFieldType::Int32 | FastFieldType::Int64 => self
                .decode_int(&f.name, f.optional, &f.operator, input, pmap)?
                .map(FastValue::Int),
            FastFieldType::Decimal => self.decode_decimal(f, input, pmap)?,
            FastFieldType::AsciiString | FastFieldType::Utf8String => {
                self.decode_str(f, input, pmap)?.map(FastValue::Str)
            }
            FastFieldType::ByteVector => match input.nullable_unsigned(f.optional)? {
                Some(len) => {
                    let len = usize::try_from(len).map_err(|_| FastError::Truncated)?;
                    Some(FastValue::Bytes(input.take(len)?.to_vec()))
                }
                None => None,
            },
            FastFieldType::Sequence(sub_fields) => self
                .decode_sequence(sub_fields, input, pmap)?
                .map(FastValue::Sequence),
            // Handled by `decode_fields`.
            FastFieldType::Group(_) => None,
        })
    }

    fn decode_sequence(
        &mut self,
        sub_fields: &[FastFieldDef],
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<Vec<DecodedFastMsg>>, FastError> {
        // First field in a FAST sequence is its length field.
        let Some((len_def, item_fields)) = sub_fields.split_first() else {
            return Ok(None);
        };
        let Some(count) = self.decode_uint(len_def, input, pmap)? else {
            return Ok(None);
        };
        // The count comes from the network. An item takes at least one byte, so reserve no
        // more than the input can hold.
        let max_items = input.rest.len();
        let capacity = usize::try_from(count).map_or(max_items, |n| n.min(max_items));
        let mut items = Vec::with_capacity(capacity);
        for _ in 0..count {
            let mut item_pmap = input.pmap()?;
            let mut item = DecodedFastMsg::default();
            self.decode_fields(item_fields, input, &mut item_pmap, &mut item)?;
            items.push(item);
        }
        Ok(Some(items))
    }

    fn decode_uint(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<u64>, FastError> {
        match &f.operator {
            FastOperator::Constant(_) if f.optional && !pmap.next_bit() => Ok(None),
            FastOperator::Constant(s) => Ok(s.parse().ok()),
            FastOperator::Default(def) if !pmap.next_bit() => Ok(parse_initial(def.as_ref())),
            FastOperator::Copy(_) | FastOperator::Increment(_) if pmap.next_bit() => {
                let value = input.nullable_unsigned(f.optional)?;
                if let Some(v) = value {
                    remember(&mut self.ints, &f.name, v.cast_signed());
                }
                Ok(value)
            }
            FastOperator::Copy(init) => Ok(match self.ints.get(&f.name) {
                Some(v) => Some(v.cast_unsigned()),
                None => parse_initial(init.as_ref()),
            }),
            FastOperator::Increment(init) => {
                let next = match self.ints.get(&f.name) {
                    Some(v) => Some(v.wrapping_add(1)),
                    None => *init,
                };
                if let Some(v) = next {
                    remember(&mut self.ints, &f.name, v);
                }
                Ok(next.map(i64::cast_unsigned))
            }
            FastOperator::Delta(init) => Ok(self
                .decode_delta(&f.name, f.optional, init.as_ref(), input)?
                .map(i64::cast_unsigned)),
            FastOperator::Default(_) | FastOperator::None | FastOperator::Tail(_) => {
                input.nullable_unsigned(f.optional)
            }
        }
    }

    fn decode_int(
        &mut self,
        name: &str,
        optional: bool,
        operator: &FastOperator,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<i64>, FastError> {
        match operator {
            FastOperator::Constant(_) if optional && !pmap.next_bit() => Ok(None),
            FastOperator::Constant(s) => Ok(s.parse().ok()),
            FastOperator::Default(def) if !pmap.next_bit() => Ok(parse_initial(def.as_ref())),
            FastOperator::Copy(_) if pmap.next_bit() => {
                let value = input.nullable_signed(optional)?;
                if let Some(v) = value {
                    remember(&mut self.ints, name, v);
                }
                Ok(value)
            }
            FastOperator::Copy(init) => Ok(match self.ints.get(name) {
                Some(v) => Some(*v),
                None => parse_initial(init.as_ref()),
            }),
            FastOperator::Delta(init) => self.decode_delta(name, optional, init.as_ref(), input),
            FastOperator::Default(_)
            | FastOperator::None
            | FastOperator::Increment(_)
            | FastOperator::Tail(_) => input.nullable_signed(optional),
        }
    }

    fn decode_delta(
        &mut self,
        name: &str,
        optional: bool,
        init: Option<&String>,
        input: &mut Input<'_>,
    ) -> Result<Option<i64>, FastError> {
        let Some(delta) = input.nullable_signed(optional)? else {
            return Ok(None);
        };
        let base = match self.ints.get(name) {
            Some(v) => *v,
            None => parse_initial(init).unwrap_or(0),
        };
        let value = base.wrapping_add(delta);
        remember(&mut self.ints, name, value);
        Ok(Some(value))
    }

    fn decode_decimal(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<FastValue>, FastError> {
        let plain = &FastOperator::None;
        let exp_name = format!("{}.exp", f.name);
        let exp_operator = f.exp_operator.as_ref().unwrap_or(plain);
        let Some(exp) = self.decode_int(&exp_name, f.optional, exp_operator, input, pmap)? else {
            return Ok(None);
        };
        let mant_name = format!("{}.mant", f.name);
        let mant_operator = f.mant_operator.as_ref().unwrap_or(plain);
        let Some(mantissa) = self.decode_int(&mant_name, false, mant_operator, input, pmap)? else {
            return Ok(None);
        };
        // Wrapping the exponent would turn a broken message into a plausible price.
        let exponent = i8::try_from(exp).map_err(|_| FastError::Truncated)?;
        Ok(Some(FastValue::Decimal { mantissa, exponent }))
    }

    fn decode_str(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<String>, FastError> {
        match &f.operator {
            FastOperator::Constant(_) if f.optional && !pmap.next_bit() => Ok(None),
            FastOperator::Constant(s) => Ok(Some(s.clone())),
            FastOperator::Default(def) if !pmap.next_bit() => Ok(def.clone()),
            FastOperator::Copy(_) if pmap.next_bit() => {
                let value = input.ascii(f.optional)?;
                if let Some(v) = &value {
                    remember(&mut self.strings, &f.name, v.clone());
                }
                Ok(value)
            }
            FastOperator::Copy(init) => Ok(self.strings.get(&f.name).or(init.as_ref()).cloned()),
            FastOperator::Default(_)
            | FastOperator::None
            | FastOperator::Increment(_)
            | FastOperator::Delta(_)
            | FastOperator::Tail(_) => input.ascii(f.optional),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::template::parse_templates_xml;

    #[test]
    fn decodes_moex_preamble_stop_bit_and_fast_message() {
        // Preamble seq=42 (LE u32) + PMAP(0xE0 = bits 1,1,1) + TID(1 -> 0x81) + Symbol("SBER") + Px(exp=-2, mant=27725)
        let xml = r#"
        <templates>
          <template name="Quote" id="1">
            <string name="Symbol" id="55"><copy/></string>
            <decimal name="MDEntryPx" id="270">
              <exponent><default value="-2"/></exponent>
              <mantissa><delta/></mantissa>
            </decimal>
          </template>
        </templates>"#;
        let reg = parse_templates_xml(xml).unwrap();
        let mut dec = FastDecoder::new(reg);

        // Encode test wire bytes:
        // PMAP: bit0=1 (TID present), bit1=1 (Symbol present), bit2=0 (exp uses default -2) -> 0b1100_0000 | 0x80 = 0xE0? Wait: 7 bits: 1100000 = 0x60 | 0x80 = 0xE0.
        // TID=1 -> 0x81
        // Symbol="SBER" -> b'S', b'B', b'E', b'R'|0x80
        // mant=27725 = 0x6C4D -> 7-bit groups: 1, 88, 77 -> 0x01, 0x58, 0x4D|0x80 = 0xCD
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&42u32.to_le_bytes());
        pkt.push(0xE0); // PMAP: 1,1,0,0,0,0,0
        pkt.push(0x81); // TID = 1
        pkt.extend_from_slice(&[b'S', b'B', b'E', b'R' | 0x80]);
        pkt.extend_from_slice(&[0x01, 0x58, 0x4D | 0x80]); // +27725

        let (seq, body) = decode_moex_preamble(&pkt).unwrap();
        assert_eq!(seq, 42);
        let (msg, consumed) = dec.decode_message(body).unwrap();
        assert_eq!(consumed, body.len());
        assert_eq!(msg.get_str("Symbol"), Some("SBER"));
        assert_eq!(msg.get_decimal("MDEntryPx"), Some((27725, -2)));
        assert_eq!(msg.get_scaled_px("MDEntryPx", 2), Some(27725));
    }
}
