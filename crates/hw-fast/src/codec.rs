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

    /// Bytes after their length.
    fn sized_bytes(&mut self, optional: bool) -> Result<Option<&'a [u8]>, FastError> {
        let Some(len) = self.nullable_unsigned(optional)? else {
            return Ok(None);
        };
        let len = usize::try_from(len).map_err(|_| FastError::Truncated)?;
        self.take(len).map(Some)
    }

    /// A unicode string is sent as sized UTF-8 bytes, without stop bits.
    fn unicode(&mut self, optional: bool) -> Result<Option<String>, FastError> {
        self.sized_bytes(optional)?
            .map(|bytes| String::from_utf8(bytes.to_vec()))
            .transpose()
            .map_err(|_| FastError::InvalidString)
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

    /// The presence map of a group or of one sequence item. It is on the wire only if one of
    /// the fields uses a bit of it (FAST 1.1, 10.5.1).
    fn pmap_for(&mut self, fields: &[FastFieldDef]) -> Result<PmapReader<'a>, FastError> {
        if fields.iter().any(uses_pmap_bit) {
            self.pmap()
        } else {
            Ok(PmapReader {
                bytes: &[],
                mask: PmapReader::FIRST_BIT,
            })
        }
    }
}

/// Whether `f` takes a bit in the presence map around it. What is inside a group or a sequence
/// item has a presence map of its own.
fn uses_pmap_bit(f: &FastFieldDef) -> bool {
    match &f.field_type {
        FastFieldType::Group(_) => f.optional,
        FastFieldType::Sequence(sub_fields) => sub_fields.first().is_some_and(uses_pmap_bit),
        FastFieldType::Decimal
        | FastFieldType::UInt32
        | FastFieldType::Int32
        | FastFieldType::UInt64
        | FastFieldType::Int64
        | FastFieldType::AsciiString
        | FastFieldType::Utf8String
        | FastFieldType::ByteVector => {
            let part = |operator: &Option<FastOperator>, optional| {
                operator
                    .as_ref()
                    .is_some_and(|op| operator_uses_pmap_bit(op, optional))
            };
            operator_uses_pmap_bit(&f.operator, f.optional)
                || part(&f.exp_operator, f.optional)
                || part(&f.mant_operator, false)
        }
    }
}

fn operator_uses_pmap_bit(operator: &FastOperator, optional: bool) -> bool {
    match operator {
        FastOperator::None | FastOperator::Delta(_) => false,
        FastOperator::Constant(_) => optional,
        FastOperator::Default(_)
        | FastOperator::Copy(_)
        | FastOperator::Increment(_)
        | FastOperator::Tail(_) => true,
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
        self.reset_with_template(None);
    }

    /// Like [`FastDecoder::reset`], but a message without a template id then uses
    /// `template`. Some senders leave the id out when it is the same as in the datagram
    /// before; pass what [`FastDecoder::last_template`] returned after that one.
    #[inline]
    pub fn reset_with_template(&mut self, template: Option<u32>) {
        self.prev_template = template.unwrap_or(0);
        self.prev.ints.clear();
        self.prev.strings.clear();
        self.prev.decimals.clear();
    }

    /// Template id of the last message, `None` if there was none since the reset.
    #[inline]
    pub fn last_template(&self) -> Option<u32> {
        (self.prev_template != 0).then_some(self.prev_template)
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
///
/// `None` is a previous value that was sent as absent: the next copy is absent too. This is not
/// the same as no entry at all, for which the initial value of the template applies.
#[derive(Default)]
struct Dictionary {
    ints: Previous<i64>,
    strings: Previous<String>,
    /// Of decimals with one operator for both parts. Otherwise each part is in `ints`.
    decimals: Previous<(i64, i8)>,
}

type Previous<V> = HashMap<String, Option<V>, RandomState>;

/// Replace the value under `name`. Copies the name only the first time.
fn remember<V>(values: &mut Previous<V>, name: &str, value: Option<V>) {
    if let Some(known) = values.get_mut(name) {
        *known = value;
    } else {
        values.insert(name.to_string(), value);
    }
}

/// The value of a copy field that is not in the message.
fn copied<V: Clone>(
    values: &Previous<V>,
    name: &str,
    initial: impl FnOnce() -> Option<V>,
) -> Option<V> {
    values.get(name).cloned().unwrap_or_else(initial)
}

/// Mantissa and exponent of a decimal in a template, such as `-0.25`.
fn parse_decimal(text: Option<&String>) -> Option<(i64, i8)> {
    let text = text?.trim();
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mantissa = format!("{whole}{fraction}").parse().ok()?;
    let exponent = i8::try_from(fraction.len()).ok()?.checked_neg()?;
    Some((mantissa, exponent))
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
                    let mut group_pmap = input.pmap_for(sub_fields)?;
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
            FastFieldType::ByteVector => input
                .sized_bytes(f.optional)?
                .map(|bytes| FastValue::Bytes(bytes.to_vec())),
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
        // The count comes from the network. Every item takes at least one byte, unless it has
        // nothing but constants, which would be pointless and is not supported.
        let count = usize::try_from(count)
            .ok()
            .filter(|&n| n <= input.rest.len())
            .ok_or(FastError::Truncated)?;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let mut item_pmap = input.pmap_for(item_fields)?;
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
                remember(&mut self.ints, &f.name, value.map(u64::cast_signed));
                Ok(value)
            }
            FastOperator::Copy(init) => {
                let initial = || parse_initial(init.as_ref()).map(u64::cast_signed);
                Ok(copied(&self.ints, &f.name, initial).map(i64::cast_unsigned))
            }
            FastOperator::Increment(init) => {
                Ok(self.incremented(&f.name, *init).map(i64::cast_unsigned))
            }
            FastOperator::Delta(init) => Ok(self
                .decode_delta(&f.name, f.optional, init.as_ref(), input)?
                .map(i64::cast_unsigned)),
            FastOperator::Default(_) | FastOperator::None | FastOperator::Tail(_) => {
                input.nullable_unsigned(f.optional)
            }
        }
    }

    /// The value of an increment field that is not in the message.
    fn incremented(&mut self, name: &str, init: Option<i64>) -> Option<i64> {
        let next = match self.ints.get(name) {
            Some(previous) => previous.map(|v| v.wrapping_add(1)),
            None => init,
        };
        remember(&mut self.ints, name, next);
        next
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
            FastOperator::Copy(_) | FastOperator::Increment(_) if pmap.next_bit() => {
                let value = input.nullable_signed(optional)?;
                remember(&mut self.ints, name, value);
                Ok(value)
            }
            FastOperator::Copy(init) => {
                Ok(copied(&self.ints, name, || parse_initial(init.as_ref())))
            }
            FastOperator::Increment(init) => Ok(self.incremented(name, *init)),
            FastOperator::Delta(init) => self.decode_delta(name, optional, init.as_ref(), input),
            FastOperator::Default(_) | FastOperator::None | FastOperator::Tail(_) => {
                input.nullable_signed(optional)
            }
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
        let base = copied(&self.ints, name, || parse_initial(init)).unwrap_or(0);
        let value = base.wrapping_add(delta);
        remember(&mut self.ints, name, Some(value));
        Ok(Some(value))
    }

    fn decode_decimal(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<FastValue>, FastError> {
        // One operator for both parts takes one presence map bit.
        let parts = match &f.operator {
            FastOperator::Constant(_) if f.optional && !pmap.next_bit() => None,
            FastOperator::Constant(s) => parse_decimal(Some(s)),
            FastOperator::Default(init) if !pmap.next_bit() => parse_decimal(init.as_ref()),
            FastOperator::Copy(init) if !pmap.next_bit() => {
                copied(&self.decimals, &f.name, || parse_decimal(init.as_ref()))
            }
            FastOperator::Copy(_) => {
                let parts = self.read_decimal(f, input, pmap)?;
                remember(&mut self.decimals, &f.name, parts);
                parts
            }
            FastOperator::Delta(init) => self.decode_decimal_delta(f, init.as_ref(), input)?,
            FastOperator::None
            | FastOperator::Default(_)
            | FastOperator::Increment(_)
            | FastOperator::Tail(_) => self.read_decimal(f, input, pmap)?,
        };
        Ok(parts.map(|(mantissa, exponent)| FastValue::Decimal { mantissa, exponent }))
    }

    /// Both parts from the wire. Each may have an operator of its own.
    fn read_decimal(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<(i64, i8)>, FastError> {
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
        Ok(Some((mantissa, exponent)))
    }

    /// Differences of both parts to the previous decimal.
    fn decode_decimal_delta(
        &mut self,
        f: &FastFieldDef,
        init: Option<&String>,
        input: &mut Input<'_>,
    ) -> Result<Option<(i64, i8)>, FastError> {
        let Some(exp_delta) = input.nullable_signed(f.optional)? else {
            return Ok(None);
        };
        let mant_delta = input.signed()?;
        let (mantissa, exponent) =
            copied(&self.decimals, &f.name, || parse_decimal(init)).unwrap_or((0, 0));
        let exponent = i8::try_from(i64::from(exponent).wrapping_add(exp_delta))
            .map_err(|_| FastError::Truncated)?;
        let parts = Some((mantissa.wrapping_add(mant_delta), exponent));
        remember(&mut self.decimals, &f.name, parts);
        Ok(parts)
    }

    fn decode_str(
        &mut self,
        f: &FastFieldDef,
        input: &mut Input<'_>,
        pmap: &mut PmapReader<'_>,
    ) -> Result<Option<String>, FastError> {
        let read = if f.field_type == FastFieldType::Utf8String {
            Input::unicode
        } else {
            Input::ascii
        };
        match &f.operator {
            FastOperator::Constant(_) if f.optional && !pmap.next_bit() => Ok(None),
            FastOperator::Constant(s) => Ok(Some(s.clone())),
            FastOperator::Default(def) if !pmap.next_bit() => Ok(def.clone()),
            FastOperator::Copy(_) if pmap.next_bit() => {
                let value = read(input, f.optional)?;
                remember(&mut self.strings, &f.name, value.clone());
                Ok(value)
            }
            FastOperator::Copy(init) => Ok(copied(&self.strings, &f.name, || init.clone())),
            FastOperator::Default(_)
            | FastOperator::None
            | FastOperator::Increment(_)
            | FastOperator::Delta(_)
            | FastOperator::Tail(_) => read(input, f.optional),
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

    #[test]
    fn a_template_id_can_be_carried_into_the_next_datagram() {
        let xml = r#"
        <templates>
          <template name="Beat" id="7"><uInt32 name="N" id="1"><copy/></uInt32></template>
        </templates>"#;
        let mut dec = FastDecoder::new(parse_templates_xml(xml).unwrap());
        assert_eq!(dec.last_template(), None);
        dec.decode_message(&[0xE0, 0x87, 0x85]).unwrap();
        assert_eq!(dec.last_template(), Some(7));

        // No template id. The value of N is not carried over: its copy has nothing to copy.
        let short = [0x80];
        dec.reset_with_template(Some(7));
        let carried = dec.decode_message(&[0xA0, 0x86]).unwrap().0;
        assert_eq!(carried.template_name, "Beat");
        assert_eq!(carried.get_uint("N"), Some(6));
        dec.reset_with_template(Some(7));
        assert_ne!(
            dec.decode_message(&short)
                .ok()
                .and_then(|(msg, _)| msg.get_uint("N")),
            Some(6)
        );

        dec.reset();
        assert!(matches!(
            dec.decode_message(&short),
            Err(FastError::UnknownTemplate(0))
        ));
    }
}
