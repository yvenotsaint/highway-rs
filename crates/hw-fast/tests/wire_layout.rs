//! Where presence maps, lengths and absent values are on the wire. The bytes are written out by
//! hand from the FAST 1.1 rules, with fields as exchanges use them in order book templates.

use hw_fast::{parse_templates_xml, DecodedFastMsg, FastDecoder, FastError, FastValue};

/// Decodes one message of template 1 that has these fields. `wire` starts after the template id.
fn decode_all(fields: &str, pmap: u8, wire: &[&[u8]]) -> DecodedFastMsg {
    let bytes = [&[pmap | 0xC0, 0x81], &*wire.concat()].concat();
    let (msg, consumed) = decode(fields, &bytes).unwrap();
    assert_eq!(consumed, bytes.len(), "{msg:?}");
    msg
}

fn decode(fields: &str, bytes: &[u8]) -> Result<(DecodedFastMsg, usize), FastError> {
    let xml = format!(r#"<template name="T" id="1">{fields}</template>"#);
    FastDecoder::new(parse_templates_xml(&xml).unwrap()).decode_message(bytes)
}

fn items(msg: &DecodedFastMsg) -> &[DecodedFastMsg] {
    msg.get_sequence("Entries").unwrap()
}

#[test]
fn sequence_items_have_no_presence_map_when_no_field_uses_it() {
    let fields = r#"
        <sequence name="Entries"><length name="N" id="268"/>
          <uInt32 name="Source" id="22"><constant value="8"/></uInt32>
          <string name="Type" id="269"/>
          <decimal name="Px" id="270" presence="optional"/>
          <int64 name="Size" id="271" presence="optional"/>
          <int64 name="Net" id="1"><delta/></int64>
          <group name="G"><uInt32 name="Inner" id="9"/></group>
          <sequence name="Legs"><length name="L" id="2"/><uInt32 name="Leg" id="3"/></sequence>
        </sequence>
        <uInt32 name="After" id="4"/>"#;
    let msg = decode_all(
        fields,
        0,
        &[
            &[0x82],                                      // two items
            &[b'0' | 0x80],                               // Type
            &[0xFF, 0x09, 0xD2],                          // Px = 1234e-1
            &[0x86],                                      // Size = 5
            &[0x83],                                      // Net = 3
            &[0x87],                                      // Inner = 7
            &[0x82, 0x81, 0x82],                          // Legs 1 and 2
            &[b'1' | 0x80, 0x80, 0x80, 0xFF, 0x88, 0x80], // no Px, no Size, Net = 2, Inner = 8
            &[0x89],                                      // After
        ],
    );
    let [bid, ask] = items(&msg) else {
        panic!("{msg:?}")
    };
    assert_eq!(bid.get_uint("Source"), Some(8));
    assert_eq!(bid.get_str("Type"), Some("0"));
    assert_eq!(bid.get_decimal("Px"), Some((1_234, -1)));
    assert_eq!(bid.get_int("Size"), Some(5));
    assert_eq!(bid.get_uint("Inner"), Some(7));
    assert_eq!(bid.get_sequence("Legs").unwrap().len(), 2);
    assert_eq!(ask.get_str("Type"), Some("1"));
    assert_eq!(ask.get_decimal("Px"), None);
    assert_eq!(ask.get_int("Net"), Some(2));
    assert_eq!(msg.get_uint("After"), Some(9));
}

/// One field that uses a bit is enough, whatever kind it is.
#[test]
fn sequence_items_have_a_presence_map_when_a_field_uses_it() {
    let one = &[0x81][..];
    for (field, pmap, wire) in [
        (r#"<uInt32 name="F"><copy/></uInt32>"#, 0xC0, one),
        (
            r#"<uInt32 name="F"><default value="1"/></uInt32>"#,
            0x80,
            &[][..],
        ),
        (
            r#"<uInt32 name="F"><increment value="1"/></uInt32>"#,
            0x80,
            &[],
        ),
        (
            r#"<int32 name="F"><increment value="1"/></int32>"#,
            0x80,
            &[],
        ),
        (
            r#"<uInt32 name="F" presence="optional"><constant value="1"/></uInt32>"#,
            0xC0,
            &[],
        ),
        (
            r#"<decimal name="F"><copy/></decimal>"#,
            0xC0,
            &[0x80, 0x81],
        ),
        (
            r#"<decimal name="F"><exponent><default value="0"/></exponent><mantissa/></decimal>"#,
            0x80,
            one,
        ),
        (
            r#"<decimal name="F"><exponent/><mantissa><copy/></mantissa></decimal>"#,
            0xC0,
            &[0x80, 0x81],
        ),
        (
            r#"<group name="G" presence="optional"><uInt32 name="F"/></group>"#,
            0xC0,
            one,
        ),
    ] {
        let fields = format!(
            r#"<sequence name="Entries"><length name="N"/><uInt32 name="A"/>{field}</sequence>"#
        );
        let msg = decode_all(&fields, 0, &[&[0x81, pmap, 0x85], wire]);
        assert_eq!(items(&msg)[0].get_uint("A"), Some(5), "{field}");
        assert_eq!(items(&msg)[0].get_decimal("F"), Some((1, 0)), "{field}");
    }
}

#[test]
fn one_operator_for_a_whole_decimal_takes_one_bit() {
    let fields = r#"
        <sequence name="Entries"><length name="N" id="268"/>
          <decimal name="Px" id="270" presence="optional"><copy/></decimal>
          <decimal name="Size" id="271" presence="optional"><copy/></decimal>
          <uInt32 name="Date" id="272" presence="optional"><copy/></uInt32>
          <string name="Board" id="336" presence="optional"><copy/></string>
        </sequence>"#;
    let msg = decode_all(
        fields,
        0,
        &[
            &[0x84],
            // Everything is sent: 1.05, 3e2, 9, "TQ".
            &[0xF8, 0xFE, 0x69 | 0x80, 0x83, 0x83, 0x8A, b'T', b'Q' | 0x80],
            // Nothing is sent, so everything is copied.
            &[0x80],
            // Size, Date and Board are sent as absent. An absent decimal has no mantissa.
            &[0xB8, 0x80, 0x80, 0x80],
            // Px is sent. What was absent stays absent, older values do not come back.
            &[0xC0, 0xFF, 0x8B],
        ],
    );
    let row = |e: &DecodedFastMsg| {
        (
            e.get_decimal("Px"),
            e.get_decimal("Size"),
            e.get_uint("Date"),
            e.get_str("Board").map(str::to_string),
        )
    };
    let full = (Some((-23, -2)), Some((3, 2)), Some(9), Some("TQ".into()));
    assert_eq!(row(&items(&msg)[0]), full);
    assert_eq!(row(&items(&msg)[1]), full);
    assert_eq!(row(&items(&msg)[2]), (Some((-23, -2)), None, None, None));
    assert_eq!(row(&items(&msg)[3]), (Some((11, -1)), None, None, None));
}

#[test]
fn whole_decimals_can_have_initial_values() {
    let fields = r#"
        <decimal name="C"><constant value="-0.25"/></decimal>
        <decimal name="D"><default value="7"/></decimal>
        <decimal name="E"><copy value="1.5"/></decimal>
        <decimal name="F" presence="optional"><default/></decimal>
        <sequence name="Entries"><length name="N"/>
          <decimal name="G"><delta value="10.5"/></decimal>
        </sequence>"#;
    let msg = decode_all(fields, 0, &[&[0x82], &[0x80, 0x81], &[0xFF, 0x82]]);
    assert_eq!(msg.get_decimal("C"), Some((-25, -2)));
    assert_eq!(msg.get_decimal("D"), Some((7, 0)));
    assert_eq!(msg.get_decimal("E"), Some((15, -1)));
    assert_eq!(msg.get_decimal("F"), None);
    assert_eq!(items(&msg)[0].get_decimal("G"), Some((106, -1)));
    assert_eq!(items(&msg)[1].get_decimal("G"), Some((108, -2)));
}

/// The length of an optional sequence is sent as length + 1, and 0 means no sequence.
#[test]
fn the_length_of_an_optional_sequence_is_nullable() {
    let fields = r#"
        <sequence name="Entries" presence="optional"><length name="N" id="1"/>
          <uInt32 name="A" id="2"/>
        </sequence>
        <uInt32 name="After" id="3"/>"#;
    let absent = decode_all(fields, 0, &[&[0x80, 0x89]]);
    assert_eq!(absent.get_sequence("Entries"), None);
    assert_eq!(absent.get_uint("After"), Some(9));
    let empty = decode_all(fields, 0, &[&[0x81, 0x89]]);
    assert_eq!(items(&empty).len(), 0);
    let two = decode_all(fields, 0, &[&[0x83, 0x81, 0x82, 0x89]]);
    assert_eq!(items(&two).len(), 2);
    assert_eq!(two.get_uint("After"), Some(9));
}

#[test]
fn unicode_strings_have_a_length_and_no_stop_bit() {
    let fields = r#"
        <string name="Must" charset="unicode"/>
        <string name="May" charset="unicode" presence="optional"/>
        <uInt32 name="After"/>"#;
    let name = "Ст-1";
    let must = &[&[0x86], name.as_bytes()].concat();
    let msg = decode_all(fields, 0, &[must, &[0x83], b"ab", &[0x89]]);
    assert_eq!(msg.fields["Must"], FastValue::Str(name.into()));
    assert_eq!(msg.get_str("May"), Some("ab"));
    assert_eq!(msg.get_uint("After"), Some(9));
    let msg = decode_all(fields, 0, &[&[0x80, 0x80, 0x89]]);
    assert_eq!(msg.get_str("Must"), Some(""));
    assert_eq!(msg.get_str("May"), None);
    let broken = decode(fields, &[0xC0, 0x81, 0x81, 0xFF, 0x80, 0x89]);
    assert!(matches!(broken, Err(FastError::InvalidString)));
}
