//! What the exchange itself calls an instrument. A path cannot show that exactly, because it
//! holds only some characters.

use bytemuck::{Pod, Zeroable};
use serde::{Deserialize, Serialize};

/// Room for the four texts in one record.
pub const MAX_NAMES_LEN: usize = 92;

/// An empty text is one that the adapter does not know, or that does not apply.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Names {
    /// The code of the exchange, exactly.
    pub code: String,
    /// For people. It is cut if it is too long for a record.
    pub name: String,
    /// The currency of the amounts, as the exchange writes it.
    pub currency: String,
    /// What the quantities count, such as `contract`.
    pub unit: String,
}

impl Names {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.texts().iter().all(|text| text.is_empty())
    }

    fn texts(&self) -> [&str; 4] {
        [&self.code, &self.currency, &self.unit, &self.name]
    }
}

/// 96-byte payload for `RecordKind::NameInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
#[repr(C)]
pub struct NamesPayload {
    /// Lengths of code, currency, unit and name, which follow each other in `text`.
    pub lens: [u8; 4],
    pub text: [u8; MAX_NAMES_LEN],
}

const _: () = assert!(std::mem::size_of::<NamesPayload>() == 96);

impl NamesPayload {
    /// `None` if the texts other than the name have no room.
    #[must_use]
    pub fn new(names: &Names) -> Option<Self> {
        let mut out = Self::zeroed();
        let mut rest = out.text.as_mut_slice();
        let mut texts = names.texts();
        let [code, currency, unit, name] = &mut texts;
        let used = [code.len(), currency.len(), unit.len()];
        let used = used.into_iter().try_fold(0, usize::checked_add)?;
        let room = MAX_NAMES_LEN.checked_sub(used)?;
        *name = start(name, room);
        for (text, len) in texts.into_iter().zip(&mut out.lens) {
            let (place, after) = rest.split_at_mut_checked(text.len())?;
            place.copy_from_slice(text.as_bytes());
            *len = u8::try_from(text.len()).ok()?;
            rest = after;
        }
        Some(out)
    }

    /// `None` if the record is damaged.
    #[must_use]
    pub fn names(&self) -> Option<Names> {
        let mut rest = self.text.as_slice();
        let mut texts = self.lens.map(|len| {
            let (text, after) = rest.split_at_checked(usize::from(len))?;
            rest = after;
            Some(std::str::from_utf8(text).ok()?.to_owned())
        });
        let [code, currency, unit, name] = &mut texts;
        Some(Names {
            code: code.take()?,
            name: name.take()?,
            currency: currency.take()?,
            unit: unit.take()?,
        })
    }
}

/// As much of `text` as fits into `room` bytes, in whole characters.
fn start(text: &str, room: usize) -> &str {
    let ends = text
        .char_indices()
        .map(|(at, c)| at.saturating_add(c.len_utf8()));
    let end = ends.take_while(|end| *end <= room).last().unwrap_or(0);
    text.get(..end).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(code: &str, name: &str) -> Names {
        Names {
            code: code.into(),
            name: name.into(),
            currency: "RUB".into(),
            unit: "contract".into(),
        }
    }

    #[test]
    fn names_survive_a_record_and_only_a_long_name_is_cut() {
        for whole in [names("AA12.5BC1", "Demo \u{416}"), Names::default()] {
            assert_eq!(NamesPayload::new(&whole).unwrap().names(), Some(whole));
        }
        // 92 - 1 - 3 - 8 = 80 bytes, which is not the end of a character of 3 bytes.
        let cut = NamesPayload::new(&names("A", &"\u{20ac}".repeat(40))).unwrap();
        assert_eq!(cut.names(), Some(names("A", &"\u{20ac}".repeat(26))));
        let full = names(&"A".repeat(81), "gone");
        let cut = NamesPayload::new(&full).unwrap().names().unwrap();
        assert_eq!((cut.code, cut.name.as_str()), (full.code, ""));
        assert_eq!(NamesPayload::new(&names(&"A".repeat(82), "")), None);
    }

    #[test]
    fn a_damaged_record_has_no_names() {
        let good = NamesPayload::new(&names("A", "B")).unwrap();
        let mut long = good;
        long.lens = [255, 0, 0, 0];
        let mut bad_text = good;
        bad_text.text[0] = 0xFF;
        assert_eq!((long.names(), bad_text.names()), (None, None));
    }
}
