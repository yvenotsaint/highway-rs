#![forbid(unsafe_code)]

//! FAST 1.1 stop-bit / PMAP / decimal wire decoder + MOEX 4-byte UDP preamble reader.

use ahash::RandomState;
use hashbrown::HashMap;
use thiserror::Error;

use crate::template::{FastFieldDef, FastFieldType, FastOperator, TemplateRegistry};

#[derive(Debug, Error)]
pub enum FastError {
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
            _ => None,
        }
    }

    pub fn get_uint(&self, name: &str) -> Option<u64> {
        match self.fields.get(name)? {
            FastValue::UInt(v) => Some(*v),
            FastValue::Int(v) if *v >= 0 => Some(*v as u64),
            _ => None,
        }
    }

    pub fn get_int(&self, name: &str) -> Option<i64> {
        match self.fields.get(name)? {
            FastValue::Int(v) => Some(*v),
            FastValue::UInt(v) => i64::try_from(*v).ok(),
            _ => None,
        }
    }

    pub fn get_decimal(&self, name: &str) -> Option<(i64, i8)> {
        match self.fields.get(name)? {
            FastValue::Decimal { mantissa, exponent } => Some((*mantissa, *exponent)),
            FastValue::Int(v) => Some((*v, 0)),
            FastValue::UInt(v) => Some((*v as i64, 0)),
            _ => None,
        }
    }

    /// Convert a FAST `(mantissa, exponent)` decimal to Highway's `decimals`-scaled `i64`.
    pub fn get_scaled_px(&self, name: &str, target_decimals: u8) -> Option<i64> {
        let (mant, exp) = self.get_decimal(name)?;
        let shift = (target_decimals as i32) + (exp as i32);
        if shift == 0 {
            Some(mant)
        } else if shift > 0 {
            mant.checked_mul(hw_types::pow10(shift.min(12) as u8))
        } else {
            Some(mant / hw_types::pow10((-shift).min(12) as u8))
        }
    }

    pub fn get_sequence(&self, name: &str) -> Option<&[DecodedFastMsg]> {
        match self.fields.get(name)? {
            FastValue::Sequence(s) => Some(s.as_slice()),
            _ => None,
        }
    }
}

/// MOEX FAST UDP packets start with a 4-byte little-endian `MsgSeqNum`.
#[inline]
pub fn decode_moex_preamble(packet: &[u8]) -> Result<(u32, &[u8]), FastError> {
    if packet.len() < 4 {
        return Err(FastError::Truncated);
    }
    let seq = u32::from_le_bytes(packet[0..4].try_into().unwrap());
    Ok((seq, &packet[4..]))
}

/// Decode a FAST 1.1 stop-bit-encoded unsigned integer. Returns `(value, bytes_consumed)`.
#[inline]
pub fn decode_unsigned_stop_bit(buf: &[u8]) -> Result<(u64, usize), FastError> {
    let mut val = 0u64;
    for (i, &b) in buf.iter().enumerate() {
        val = (val << 7) | u64::from(b & 0x7F);
        if (b & 0x80) != 0 {
            return Ok((val, i + 1));
        }
    }
    Err(FastError::Truncated)
}

/// Decode a FAST 1.1 stop-bit-encoded signed integer (two's complement sign-extended).
#[inline]
pub fn decode_signed_stop_bit(buf: &[u8]) -> Result<(i64, usize), FastError> {
    if buf.is_empty() {
        return Err(FastError::Truncated);
    }
    let negative = (buf[0] & 0x40) != 0;
    let mut val: i64 = if negative { -1 } else { 0 };
    for (i, &b) in buf.iter().enumerate() {
        val = (val << 7) | i64::from(b & 0x7F);
        if (b & 0x80) != 0 {
            return Ok((val, i + 1));
        }
    }
    Err(FastError::Truncated)
}

/// Decode a FAST 1.1 Presence Map (PMAP) into up to 64 bits (MSB first).
#[inline]
pub fn decode_pmap(buf: &[u8]) -> Result<(u64, usize, usize), FastError> {
    let mut bits = 0u64;
    let mut bit_count = 0usize;
    for (i, &b) in buf.iter().enumerate() {
        bits = (bits << 7) | u64::from(b & 0x7F);
        bit_count += 7;
        if (b & 0x80) != 0 {
            return Ok((bits, bit_count, i + 1));
        }
    }
    Err(FastError::Truncated)
}

struct PmapReader {
    bits: u64,
    total_bits: usize,
    pos: usize,
}

impl PmapReader {
    fn new(bits: u64, total_bits: usize) -> Self {
        Self {
            bits,
            total_bits,
            pos: 0,
        }
    }

    #[inline]
    fn next_bit(&mut self) -> bool {
        if self.pos >= self.total_bits {
            return false;
        }
        let shift = self.total_bits - 1 - self.pos;
        self.pos += 1;
        ((self.bits >> shift) & 1) != 0
    }
}

fn decode_ascii(buf: &[u8], optional: bool) -> Result<(Option<String>, usize), FastError> {
    if buf.is_empty() {
        return Err(FastError::Truncated);
    }
    if optional && buf[0] == 0x80 {
        return Ok((None, 1));
    }
    let mut out = Vec::new();
    for (i, &b) in buf.iter().enumerate() {
        let ch = b & 0x7F;
        if ch != 0 {
            out.push(ch);
        }
        if (b & 0x80) != 0 {
            let s = String::from_utf8(out).map_err(|_| FastError::InvalidString)?;
            return Ok((Some(s), i + 1));
        }
    }
    Err(FastError::Truncated)
}

/// Stateful FAST 1.1 message decoder (call `reset()` at the start of every UDP datagram).
pub struct FastDecoder {
    registry: TemplateRegistry,
    prev_int: HashMap<String, i64, RandomState>,
    prev_str: HashMap<String, String, RandomState>,
}

impl FastDecoder {
    pub fn new(registry: TemplateRegistry) -> Self {
        Self {
            registry,
            prev_int: HashMap::with_hasher(RandomState::new()),
            prev_str: HashMap::with_hasher(RandomState::new()),
        }
    }

    #[inline]
    pub fn reset(&mut self) {
        self.prev_int.clear();
        self.prev_str.clear();
    }

    /// Decode one FAST message from `buf`, returning `(DecodedFastMsg, bytes_consumed)`.
    pub fn decode_message(&mut self, buf: &[u8]) -> Result<(DecodedFastMsg, usize), FastError> {
        let (pmap_bits, pmap_len, mut off) = decode_pmap(buf)?;
        let mut pmap = PmapReader::new(pmap_bits, pmap_len);

        let tid = if pmap.next_bit() {
            let (v, n) = decode_unsigned_stop_bit(&buf[off..])?;
            off += n;
            v as u32
        } else {
            *self.prev_int.get("__tid__").unwrap_or(&0) as u32
        };
        self.prev_int.insert("__tid__".into(), tid as i64);

        let tpl = self
            .registry
            .get(tid)
            .ok_or(FastError::UnknownTemplate(tid))?
            .clone();

        let mut msg = DecodedFastMsg {
            template_id: tpl.id,
            template_name: tpl.name.clone(),
            fields: HashMap::with_hasher(RandomState::new()),
        };

        off = self.decode_fields(&tpl.fields, buf, off, &mut pmap, &mut msg)?;
        Ok((msg, off))
    }

    fn decode_fields(
        &mut self,
        fields: &[FastFieldDef],
        buf: &[u8],
        mut off: usize,
        pmap: &mut PmapReader,
        out: &mut DecodedFastMsg,
    ) -> Result<usize, FastError> {
        for f in fields {
            match &f.field_type {
                FastFieldType::UInt32 | FastFieldType::UInt64 => {
                    if let Some(v) = self.decode_uint_field(f, buf, &mut off, pmap)? {
                        out.fields.insert(f.name.clone(), FastValue::UInt(v));
                    }
                }
                FastFieldType::Int32 | FastFieldType::Int64 => {
                    if let Some(v) = self.decode_int_field(f, buf, &mut off, pmap)? {
                        out.fields.insert(f.name.clone(), FastValue::Int(v));
                    }
                }
                FastFieldType::Decimal => {
                    if let Some((m, e)) = self.decode_decimal_field(f, buf, &mut off, pmap)? {
                        out.fields.insert(
                            f.name.clone(),
                            FastValue::Decimal {
                                mantissa: m,
                                exponent: e,
                            },
                        );
                    }
                }
                FastFieldType::AsciiString | FastFieldType::Utf8String => {
                    if let Some(s) = self.decode_str_field(f, buf, &mut off, pmap)? {
                        out.fields.insert(f.name.clone(), FastValue::Str(s));
                    }
                }
                FastFieldType::ByteVector => {
                    let (len, n) = decode_unsigned_stop_bit(&buf[off..])?;
                    off += n;
                    let actual_len = if f.optional {
                        if len == 0 {
                            continue;
                        }
                        (len - 1) as usize
                    } else {
                        len as usize
                    };
                    if off + actual_len > buf.len() {
                        return Err(FastError::Truncated);
                    }
                    out.fields.insert(
                        f.name.clone(),
                        FastValue::Bytes(buf[off..off + actual_len].to_vec()),
                    );
                    off += actual_len;
                }
                FastFieldType::Sequence(sub_fields) => {
                    // First field in a FAST sequence is its length field.
                    let Some(len_def) = sub_fields.first() else {
                        continue;
                    };
                    let Some(count) = self.decode_uint_field(len_def, buf, &mut off, pmap)? else {
                        continue;
                    };
                    let mut items = Vec::with_capacity(count as usize);
                    for _ in 0..count {
                        let (sp_bits, sp_len, consumed) = decode_pmap(&buf[off..])?;
                        off += consumed;
                        let mut spmap = PmapReader::new(sp_bits, sp_len);
                        let mut item = DecodedFastMsg::default();
                        off = self.decode_fields(&sub_fields[1..], buf, off, &mut spmap, &mut item)?;
                        items.push(item);
                    }
                    out.fields.insert(f.name.clone(), FastValue::Sequence(items));
                }
                FastFieldType::Group(sub_fields) => {
                    if f.optional && !pmap.next_bit() {
                        continue;
                    }
                    let (gp_bits, gp_len, consumed) = decode_pmap(&buf[off..])?;
                    off += consumed;
                    let mut gpmap = PmapReader::new(gp_bits, gp_len);
                    off = self.decode_fields(sub_fields, buf, off, &mut gpmap, out)?;
                }
            }
        }
        Ok(off)
    }

    fn decode_uint_field(
        &mut self,
        f: &FastFieldDef,
        buf: &[u8],
        off: &mut usize,
        pmap: &mut PmapReader,
    ) -> Result<Option<u64>, FastError> {
        match &f.operator {
            FastOperator::Constant(s) => {
                if f.optional && !pmap.next_bit() {
                    return Ok(None);
                }
                Ok(s.parse().ok())
            }
            FastOperator::Default(def) => {
                if !pmap.next_bit() {
                    return Ok(def.as_deref().and_then(|s| s.parse().ok()));
                }
                let (v, n) = decode_unsigned_stop_bit(&buf[*off..])?;
                *off += n;
                Ok(if f.optional {
                    if v == 0 { None } else { Some(v - 1) }
                } else {
                    Some(v)
                })
            }
            FastOperator::Copy(init) => {
                if pmap.next_bit() {
                    let (v, n) = decode_unsigned_stop_bit(&buf[*off..])?;
                    *off += n;
                    let actual = if f.optional {
                        if v == 0 { None } else { Some(v - 1) }
                    } else {
                        Some(v)
                    };
                    if let Some(a) = actual {
                        self.prev_int.insert(f.name.clone(), a as i64);
                    }
                    Ok(actual)
                } else {
                    Ok(self
                        .prev_int
                        .get(&f.name)
                        .map(|&v| v as u64)
                        .or_else(|| init.as_deref().and_then(|s| s.parse().ok())))
                }
            }
            FastOperator::Increment(init) => {
                if pmap.next_bit() {
                    let (v, n) = decode_unsigned_stop_bit(&buf[*off..])?;
                    *off += n;
                    let actual = if f.optional {
                        if v == 0 { None } else { Some(v - 1) }
                    } else {
                        Some(v)
                    };
                    if let Some(a) = actual {
                        self.prev_int.insert(f.name.clone(), a as i64);
                    }
                    Ok(actual)
                } else {
                    let next = self
                        .prev_int
                        .get(&f.name)
                        .map(|&v| v + 1)
                        .or(*init);
                    if let Some(n) = next {
                        self.prev_int.insert(f.name.clone(), n);
                        Ok(Some(n as u64))
                    } else {
                        Ok(None)
                    }
                }
            }
            FastOperator::Delta(init) => {
                let (d, n) = decode_signed_stop_bit(&buf[*off..])?;
                *off += n;
                if f.optional && d == 0 {
                    return Ok(None);
                }
                let delta = if f.optional && d > 0 { d - 1 } else { d };
                let base = self
                    .prev_int
                    .get(&f.name)
                    .copied()
                    .or_else(|| init.as_deref().and_then(|s| s.parse().ok()))
                    .unwrap_or(0);
                let val = base.wrapping_add(delta);
                self.prev_int.insert(f.name.clone(), val);
                Ok(Some(val as u64))
            }
            FastOperator::None | FastOperator::Tail(_) => {
                let (v, n) = decode_unsigned_stop_bit(&buf[*off..])?;
                *off += n;
                Ok(if f.optional {
                    if v == 0 { None } else { Some(v - 1) }
                } else {
                    Some(v)
                })
            }
        }
    }

    fn decode_int_field(
        &mut self,
        f: &FastFieldDef,
        buf: &[u8],
        off: &mut usize,
        pmap: &mut PmapReader,
    ) -> Result<Option<i64>, FastError> {
        match &f.operator {
            FastOperator::Constant(s) => {
                if f.optional && !pmap.next_bit() {
                    return Ok(None);
                }
                Ok(s.parse().ok())
            }
            FastOperator::Default(def) => {
                if !pmap.next_bit() {
                    return Ok(def.as_deref().and_then(|s| s.parse().ok()));
                }
                let (v, n) = decode_signed_stop_bit(&buf[*off..])?;
                *off += n;
                Ok(if f.optional {
                    if v == 0 { None } else if v > 0 { Some(v - 1) } else { Some(v) }
                } else {
                    Some(v)
                })
            }
            FastOperator::Copy(init) => {
                if pmap.next_bit() {
                    let (v, n) = decode_signed_stop_bit(&buf[*off..])?;
                    *off += n;
                    let actual = if f.optional {
                        if v == 0 { None } else if v > 0 { Some(v - 1) } else { Some(v) }
                    } else {
                        Some(v)
                    };
                    if let Some(a) = actual {
                        self.prev_int.insert(f.name.clone(), a);
                    }
                    Ok(actual)
                } else {
                    Ok(self
                        .prev_int
                        .get(&f.name)
                        .copied()
                        .or_else(|| init.as_deref().and_then(|s| s.parse().ok())))
                }
            }
            FastOperator::Delta(init) => {
                let (d, n) = decode_signed_stop_bit(&buf[*off..])?;
                *off += n;
                if f.optional && d == 0 {
                    return Ok(None);
                }
                let delta = if f.optional && d > 0 { d - 1 } else { d };
                let base = self
                    .prev_int
                    .get(&f.name)
                    .copied()
                    .or_else(|| init.as_deref().and_then(|s| s.parse().ok()))
                    .unwrap_or(0);
                let val = base.wrapping_add(delta);
                self.prev_int.insert(f.name.clone(), val);
                Ok(Some(val))
            }
            _ => {
                let (v, n) = decode_signed_stop_bit(&buf[*off..])?;
                *off += n;
                Ok(if f.optional {
                    if v == 0 { None } else if v > 0 { Some(v - 1) } else { Some(v) }
                } else {
                    Some(v)
                })
            }
        }
    }

    fn decode_decimal_field(
        &mut self,
        f: &FastFieldDef,
        buf: &[u8],
        off: &mut usize,
        pmap: &mut PmapReader,
    ) -> Result<Option<(i64, i8)>, FastError> {
        let exp_def = FastFieldDef {
            name: format!("{}.exp", f.name),
            id: f.id,
            field_type: FastFieldType::Int32,
            optional: f.optional,
            operator: f.exp_operator.clone().unwrap_or(FastOperator::None),
            exp_operator: None,
            mant_operator: None,
        };
        let Some(exp) = self.decode_int_field(&exp_def, buf, off, pmap)? else {
            return Ok(None);
        };
        let mant_def = FastFieldDef {
            name: format!("{}.mant", f.name),
            id: f.id,
            field_type: FastFieldType::Int64,
            optional: false,
            operator: f.mant_operator.clone().unwrap_or(FastOperator::None),
            exp_operator: None,
            mant_operator: None,
        };
        let Some(mant) = self.decode_int_field(&mant_def, buf, off, pmap)? else {
            return Ok(None);
        };
        Ok(Some((mant, exp as i8)))
    }

    fn decode_str_field(
        &mut self,
        f: &FastFieldDef,
        buf: &[u8],
        off: &mut usize,
        pmap: &mut PmapReader,
    ) -> Result<Option<String>, FastError> {
        match &f.operator {
            FastOperator::Constant(s) => {
                if f.optional && !pmap.next_bit() {
                    return Ok(None);
                }
                Ok(Some(s.clone()))
            }
            FastOperator::Default(def) => {
                if !pmap.next_bit() {
                    return Ok(def.clone());
                }
                let (s, n) = decode_ascii(&buf[*off..], f.optional)?;
                *off += n;
                Ok(s)
            }
            FastOperator::Copy(init) => {
                if pmap.next_bit() {
                    let (s, n) = decode_ascii(&buf[*off..], f.optional)?;
                    *off += n;
                    if let Some(ref v) = s {
                        self.prev_str.insert(f.name.clone(), v.clone());
                    }
                    Ok(s)
                } else {
                    Ok(self.prev_str.get(&f.name).cloned().or_else(|| init.clone()))
                }
            }
            _ => {
                let (s, n) = decode_ascii(&buf[*off..], f.optional)?;
                *off += n;
                Ok(s)
            }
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
