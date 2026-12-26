//! The small templates of the tests against the official ones, if they are there.

use hw_fast::{parse_templates_xml, FastFieldDef, FastFieldType};

use crate::test_support::{official, OWN_ASTS, OWN_SPECTRA};

/// Every field of `own` is in `official` with the same type and operator, in the same order.
fn assert_follows(own: &[FastFieldDef], official: &[FastFieldDef], template: &str) {
    let mut rest = official.iter();
    for field in own {
        let name = &field.name;
        let same = rest.find(|f| f.name == *name);
        let same = same.unwrap_or_else(|| panic!("{template}: no {name}, or not in this order"));
        assert_eq!(field.optional, same.optional, "{template}: {name}");
        assert_eq!(field.operator, same.operator, "{template}: {name}");
        if let (FastFieldType::Sequence(own), FastFieldType::Sequence(official)) =
            (&field.field_type, &same.field_type)
        {
            assert_follows(own, official, template);
        } else {
            assert_eq!(field.field_type, same.field_type, "{template}: {name}");
        }
    }
}

#[test]
fn own_templates_follow_the_official_ones() {
    for (file, own, ids) in [
        (
            "FIX50SP2-2025-Oct.xml",
            OWN_ASTS,
            &[
                2106, 2107, 2108, 2704, 2803, 2811, 2821, 2823, 2910, 2915, 2920, 3700, 3701, 3710,
                3711, 3813,
            ][..],
        ),
        (
            "spectra-templates.xml",
            OWN_SPECTRA,
            &[4, 6, 7, 30, 31, 32, 37, 45, 47, 48],
        ),
    ] {
        let own = parse_templates_xml(own).unwrap();
        assert_eq!(own.len(), ids.len());
        let Some(xml) = official(file) else {
            continue;
        };
        let official = parse_templates_xml(&xml).unwrap();
        for &id in ids {
            let (own, official) = (own.get(id).unwrap(), official.get(id).unwrap());
            assert_eq!(own.name, official.name);
            assert_follows(&own.fields, &official.fields, &own.name);
        }
    }
}
