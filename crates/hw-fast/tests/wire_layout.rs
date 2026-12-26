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

/// Tail replaces the end of the last value. Without its presence map bit the value is repeated.
#[test]
fn a_tail_replaces_the_end_of_the_last_value() {
    for (kind, wire) in [
        // "ABCD", then the tail "XY", nothing, a longer value, absent, a tail after that.
        (
            r#"<string name="F" presence="optional"><tail value="ABZZ"/></string>"#,
            [
                &[0xC0, b'C', b'D' | 0x80][..],
                &[0xC0, b'X', b'Y' | 0x80],
                &[0x80],
                &[0xC0, b'1', b'2', b'3', b'4', b'5' | 0x80],
                &[0xC0, 0x80],
                &[0x80],
                &[0xC0, b'Q' | 0x80],
            ]
            .concat(),
        ),
        (
            r#"<byteVector name="F" presence="optional"><tail value="41 42 5A5a"/></byteVector>"#,
            [
                &[0xC0, 0x83, b'C', b'D'][..],
                &[0xC0, 0x83, b'X', b'Y'],
                &[0x80],
                &[0xC0, 0x86, b'1', b'2', b'3', b'4', b'5'],
                &[0xC0, 0x80],
                &[0x80],
                &[0xC0, 0x82, b'Q'],
            ]
            .concat(),
        ),
    ] {
        let want = [
            Some("ABCD"),
            Some("ABXY"),
            Some("ABXY"),
            Some("12345"),
            None,
            None,
            Some("ABZQ"),
        ];
        assert_eq!(texts(kind, 7, &wire), want, "{kind}");
    }
}

#[test]
fn a_delta_changes_one_end_of_the_last_value() {
    for (kind, wire) in [
        (
            r#"<string name="F" presence="optional"><delta value="SiH7"/></string>"#,
            [
                &[0x82, b'8' | 0x80][..],   // one off the end, then "8"
                &[0xFD, b'M', b'i' | 0x80], // two off the front, then "Mi" before it
                &[0x80],                    // absent
                &[0x81, 0x80],              // the same again
                &[0xFF, b'x' | 0x80],       // nothing off the front
            ]
            .concat(),
        ),
        (
            r#"<byteVector name="F" presence="optional"><delta value="53694837"/></byteVector>"#,
            [
                &[0x82, 0x81, b'8'][..],
                &[0xFD, 0x82, b'M', b'i'],
                &[0x80],
                &[0x81, 0x80],
                &[0xFF, 0x81, b'x'],
            ]
            .concat(),
        ),
    ] {
        let want = [Some("SiH8"), Some("MiH8"), None, Some("MiH8"), Some("xMiH8")];
        assert_eq!(texts(kind, 5, &wire), want, "{kind}");
    }
    let field = r#"<string name="F"><delta value="AB"/></string>"#;
    for removed in [0x83, 0xFC] {
        assert!(decode(field, &[0xC0, 0x81, removed, 0x80]).is_err());
    }
}

/// The values of `field` in `count` sequence items.
fn texts(field: &str, count: u8, items_on_wire: &[u8]) -> Vec<Option<&'static str>> {
    let fields = format!(r#"<sequence name="Entries"><length name="N"/>{field}</sequence>"#);
    let msg = decode_all(&fields, 0, &[&[count | 0x80], items_on_wire]);
    let text = |item: &DecodedFastMsg| match item.fields.get("F")? {
        FastValue::Str(text) => Some(&*text.clone().leak()),
        FastValue::Bytes(bytes) => Some(&*String::from_utf8(bytes.clone()).unwrap().leak()),
        other => panic!("{other:?}"),
    };
    items(&msg).iter().map(text).collect()
}

/// A fault in an earlier version: byte vectors were read as if they had no operator.
#[test]
fn byte_vectors_can_have_every_operator() {
    let fields = r#"
        <byteVector name="C"><constant value="4d4F"/></byteVector>
        <byteVector name="D"><default value="01ff"/></byteVector>
        <sequence name="Entries"><length name="N"/>
          <byteVector name="F" presence="optional"><copy/></byteVector>
        </sequence>
        <uInt32 name="After"/>"#;
    let copies = [&[0x84][..], &[0xC0, 0x83, 1, 0x80], &[0x80], &[0xC0, 0x80], &[0x80]].concat();
    let msg = decode_all(fields, 0, &[&copies, &[0x89]]);
    assert_eq!(msg.fields["C"], FastValue::Bytes(b"MO".into()));
    assert_eq!(msg.fields["D"], FastValue::Bytes(vec![1, 0xFF]));
    let sent = Some(&FastValue::Bytes(vec![1, 0x80]));
    let got: Vec<_> = items(&msg).iter().map(|i| i.fields.get("F")).collect();
    assert_eq!(got, [sent, sent, None, None]);
    assert_eq!(msg.get_uint("After"), Some(9));
}

#[test]
fn an_operator_that_the_type_cannot_have_is_refused() {
    for field in [
        r#"<uInt32 name="F"><tail/></uInt32>"#,
        r#"<string name="F"><increment/></string>"#,
        r#"<byteVector name="F"><increment/></byteVector>"#,
        r#"<decimal name="F"><increment/></decimal>"#,
        r#"<decimal name="F"><exponent/><mantissa><tail/></mantissa></decimal>"#,
    ] {
        let xml = format!(r#"<template name="T" id="1">{field}</template>"#);
        assert!(parse_templates_xml(&xml).is_err(), "{field}");
    }
}
