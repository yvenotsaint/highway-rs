//! Truncated, oversized and random input. None of it may panic, over-allocate or be
//! mistaken for a valid message.

use hw_fast::{
    decode_moex_preamble, decode_pmap, decode_signed_stop_bit, decode_unsigned_stop_bit,
    parse_templates_xml, DecodedFastMsg, FastDecoder, FastError, FastValue,
};

const XML: &str = r#"
<templates>
  <template name="All" id="1">
    <uInt32 name="Seq" id="34"/>
    <int64 name="Net" id="1" presence="optional"/>
    <string name="Symbol" id="55"><copy/></string>
    <byteVector name="Raw" id="96"/>
    <byteVector name="RawOpt" id="97" presence="optional"/>
    <decimal name="Px" id="270"><exponent/><mantissa/></decimal>
    <group name="G" presence="optional"><uInt32 name="Inner" id="9"><increment/></uInt32></group>
    <sequence name="Entries">
      <length name="NoEntries" id="268"/>
      <uInt64 name="Size" id="271"><copy/></uInt64>
    </sequence>
  </template>
  <template name="Bytes" id="2"><byteVector name="Raw" id="96"/></template>
  <template name="BytesOpt" id="3"><byteVector name="Raw" id="96" presence="optional"/></template>
  <template name="List" id="4">
    <sequence name="Entries"><length name="N" id="268"/><uInt32 name="A" id="1"/></sequence>
  </template>
  <template name="Decimal" id="5"><decimal name="Px" id="270"/></template>
  <template name="Wide" id="6">WIDE</template>
</templates>"#;

/// Template 6 has 80 default fields, more than a 64-bit presence map can hold.
fn decoder() -> FastDecoder {
    let wide: String = (0..80)
        .map(|i| format!(r#"<uInt32 name="F{i}" id="{i}"><default value="7"/></uInt32>"#))
        .collect();
    FastDecoder::new(parse_templates_xml(&XML.replace("WIDE", &wide)).unwrap())
}

/// Stop-bit encoding of the lowest `7 * len` bits.
fn stop_bits(value: u64, len: u32) -> Vec<u8> {
    let mut bytes: Vec<u8> = (0..len)
        .rev()
        .map(|i| (value.checked_shr(7 * i).unwrap_or(0) & 0x7F) as u8)
        .collect();
    *bytes.last_mut().unwrap() |= 0x80;
    bytes
}

/// Presence map with only the template id bit set, template id, body.
fn message(template: u64, body: &[&[u8]]) -> Vec<u8> {
    [&[0xC0], &*stop_bits(template, 1), &body.concat()].concat()
}

fn full_message() -> Vec<u8> {
    let mut msg = message(
        1,
        &[
            &[0x85],                    // Seq = 5
            &[0x80],                    // Net is absent
            &[b'A', b'B', b'C' | 0x80], // Symbol
            &[0x82, 0x01, 0xFF],        // Raw
            &[0x82, 0x09],              // RawOpt, sent as length + 1
            &[0xFE, 0x01, 0x58, 0xCD],  // Px = 27725e-2
            &[0xC0, 0x87],              // G: Inner = 7
            &[0x82],                    // two entries
            &[0xC0, 0x83],              // Size = 3
            &[0x80],                    // Size is copied
        ],
    );
    msg[0] = 0xF0; // template id, Symbol and G are present
    msg
}

fn decode(bytes: &[u8]) -> Result<(DecodedFastMsg, usize), FastError> {
    decoder().decode_message(bytes)
}

#[test]
fn a_message_with_every_field_type_decodes() {
    let bytes = full_message();
    let (msg, consumed) = decode(&bytes).unwrap();
    assert_eq!(consumed, bytes.len());
    assert_eq!(msg.template_name, "All");
    assert_eq!(msg.get_uint("Seq"), Some(5));
    assert_eq!(msg.get_int("Net"), None);
    assert_eq!(msg.get_str("Symbol"), Some("ABC"));
    assert_eq!(msg.fields["Raw"], FastValue::Bytes(vec![1, 0xFF]));
    assert_eq!(msg.fields["RawOpt"], FastValue::Bytes(vec![9]));
    assert_eq!(msg.get_decimal("Px"), Some((27_725, -2)));
    assert_eq!(msg.get_uint("Inner"), Some(7));
    let sizes: Vec<_> = msg
        .get_sequence("Entries")
        .unwrap()
        .iter()
        .map(|e| e.get_uint("Size"))
        .collect();
    assert_eq!(sizes, [Some(3), Some(3)]);
}

#[test]
fn every_truncated_message_is_rejected() {
    let bytes = full_message();
    for end in 0..bytes.len() {
        let result = decode(&bytes[..end]);
        assert!(
            matches!(result, Err(FastError::Truncated)),
            "{end}: {result:?}"
        );
    }
    for bytes in [&[][..], &[0x01], &[0x7F; 20]] {
        assert!(decode_unsigned_stop_bit(bytes).is_err());
        assert!(decode_signed_stop_bit(bytes).is_err());
        assert!(decode_pmap(bytes).is_err());
    }
    for len in 0..4 {
        assert!(decode_moex_preamble(&[1; 4][..len]).is_err());
    }
}

#[test]
fn declared_lengths_beyond_the_input_are_rejected() {
    for template in [2, 3, 4] {
        for (value, len) in [
            (3, 1),
            (1 << 31, 5),
            (1 << 40, 6),
            (u64::MAX - 5, 10),
            (u64::MAX, 10),
        ] {
            let bytes = message(template, &[&stop_bits(value, len), &[0x80]]);
            let result = decode(&bytes);
            assert!(
                matches!(result, Err(FastError::Truncated)),
                "{template} {value}: {result:?}"
            );
        }
    }
}

#[test]
fn template_ids_beyond_u32_are_not_cut_down_to_a_known_one() {
    let mut dec = decoder();
    let bytes = [&[0xC0][..], &stop_bits((1 << 32) + 2, 5), &[0x80]].concat();
    assert!(matches!(
        dec.decode_message(&bytes),
        Err(FastError::UnknownTemplate(u32::MAX))
    ));
    assert!(matches!(
        decode(&message(99, &[])),
        Err(FastError::UnknownTemplate(99))
    ));
    // No template id, and none before it.
    assert!(matches!(
        decode(&[0x80]),
        Err(FastError::UnknownTemplate(0))
    ));
}

#[test]
fn decimal_exponents_beyond_i8_are_rejected() {
    for exponent in [-128_i64, -2, 0, 127] {
        let bytes = message(5, &[&stop_bits(exponent.cast_unsigned(), 2), &[0x81]]);
        let px = decode(&bytes).unwrap().0.get_decimal("Px");
        assert_eq!(px, Some((1, i8::try_from(exponent).unwrap())));
    }
    // 254 would wrap to -2.
    for exponent in [128_i64, 254, -129] {
        let bytes = message(5, &[&stop_bits(exponent.cast_unsigned(), 2), &[0x81]]);
        assert!(decode(&bytes).is_err(), "{exponent}");
    }
}

#[test]
fn presence_maps_longer_than_64_bits_keep_every_bit() {
    // Bit 0 is the template id; of the fields only F0 and F79 are sent.
    let mut bits = [false; 84];
    for at in [0, 1, 80] {
        bits[at] = true;
    }
    let mut pmap: Vec<u8> = bits
        .chunks(7)
        .map(|c| c.iter().fold(0, |b, &bit| b << 1 | u8::from(bit)))
        .collect();
    *pmap.last_mut().unwrap() |= 0x80;
    let bytes = [&*pmap, &[0x86, 0x81, 0x82]].concat();
    let (msg, consumed) = decode(&bytes).unwrap();
    assert_eq!(consumed, bytes.len());
    assert_eq!(msg.get_uint("F0"), Some(1));
    assert_eq!(msg.get_uint("F1"), Some(7));
    assert_eq!(msg.get_uint("F79"), Some(2));
}

#[test]
fn random_input_never_panics() {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let mut dec = decoder();
    let full = full_message();
    let mut accepted = 0;
    for round in 0..200_000 {
        let mut bytes = full.clone();
        if round % 2 == 0 {
            for _ in 0..=random() % 3 {
                let at = random() as usize % bytes.len();
                bytes[at] = random() as u8;
            }
        } else {
            bytes = (0..random() % 40).map(|_| random() as u8).collect();
            bytes.splice(0..0, [0xFF, 0x80 | (random() % 8) as u8]);
        }
        if let Ok((_, consumed)) = dec.decode_message(&bytes) {
            assert!(consumed <= bytes.len());
            accepted += 1;
        }
    }
    assert!(accepted > 1_000, "{accepted}");
}

#[test]
fn numbers_that_do_not_fit_are_absent() {
    let mut msg = DecodedFastMsg::default();
    msg.fields.insert("Big".into(), FastValue::UInt(u64::MAX));
    msg.fields.insert("Neg".into(), FastValue::Int(-1));
    msg.fields.insert(
        "Px".into(),
        FastValue::Decimal {
            mantissa: 27_725,
            exponent: -2,
        },
    );
    assert_eq!(msg.get_int("Big"), None);
    assert_eq!(msg.get_decimal("Big"), None);
    assert_eq!(msg.get_uint("Neg"), None);
    assert_eq!(msg.get_scaled_px("Px", 4), Some(2_772_500));
    assert_eq!(msg.get_scaled_px("Px", 0), Some(277));
}

/// A fault in an earlier version: the first bits were lost, and another number came out.
#[test]
fn integers_over_64_bits_are_rejected() {
    let zeros = |n: usize| vec![0u8; n];
    let max = stop_bits(u64::MAX, 10);
    assert_eq!(decode_unsigned_stop_bit(&max).unwrap(), (u64::MAX, 10));
    // Leading zeros do no harm.
    let padded = [zeros(3), max.clone()].concat();
    assert_eq!(decode_unsigned_stop_bit(&padded).unwrap(), (u64::MAX, 13));
    let over = [&[0x02], &max[1..]].concat();
    assert!(decode_unsigned_stop_bit(&over).is_err());
    assert!(decode_unsigned_stop_bit(&[&[1], &*zeros(10), &[0x80]].concat()).is_err());

    // The sign fills the first byte.
    let mut min = stop_bits(1 << 63, 10);
    min[0] = 0x7F;
    assert_eq!(decode_signed_stop_bit(&min).unwrap(), (i64::MIN, 10));
    let max = stop_bits(i64::MAX.cast_unsigned(), 10);
    assert_eq!(decode_signed_stop_bit(&max).unwrap(), (i64::MAX, 10));
    for first in [0x01, 0x7E] {
        let mut over = min.clone();
        over[0] = first;
        assert!(decode_signed_stop_bit(&over).is_err(), "{first}");
    }
}

/// A fault in an earlier version: every factor above 10^12 was taken for 10^12.
#[test]
fn decimals_are_scaled_by_any_power_of_ten() {
    let scaled = |mantissa, exponent, decimals| {
        let mut msg = DecodedFastMsg::default();
        let px = FastValue::Decimal { mantissa, exponent };
        msg.fields.insert("Px".into(), px);
        msg.get_scaled_px("Px", decimals)
    };
    assert_eq!(scaled(5, 10, 4), Some(500_000_000_000_000));
    assert_eq!(scaled(-9, 18, 0), Some(-9_000_000_000_000_000_000));
    assert_eq!(scaled(5_000_000_000_000_000, -15, 0), Some(5));
    assert_eq!(scaled(i64::MAX, -19, 0), Some(0));
    assert_eq!(scaled(i64::MAX, -128, 0), Some(0));
    assert_eq!(scaled(1, 19, 0), None);
    assert_eq!(scaled(0, 127, 255), Some(0));
}

#[test]
fn damaged_template_files_never_panic() {
    for end in (0..XML.len()).filter(|&at| XML.is_char_boundary(at)) {
        let _ = parse_templates_xml(&XML[..end]);
        let _ = parse_templates_xml(&XML[end..]);
        let _ = parse_templates_xml(&format!(
            "{}{}",
            &XML[..end],
            &XML[(end + 1).min(XML.len())..]
        ));
    }
    assert!(parse_templates_xml(r#"<template name="A" id="1""#).is_err());
    assert!(parse_templates_xml(r#"<template name="A" id="1"><uInt32 name="B"/>"#).is_err());
}

#[test]
fn template_nesting_is_limited() {
    let nested = |depth: usize| {
        let xml = format!(
            r#"<template name="A" id="1">{}<uInt32 name="B"/>{}</template>"#,
            "<group>".repeat(depth),
            "</group>".repeat(depth)
        );
        parse_templates_xml(&xml).map(|reg| reg.len())
    };
    assert_eq!(nested(16).unwrap(), 1);
    assert!(nested(17).is_err());
}
