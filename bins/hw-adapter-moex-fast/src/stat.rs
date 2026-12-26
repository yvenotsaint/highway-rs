//! One value of an instrument as MOEX sent it.

use hw_types::KeyId;

use crate::fields::{scaled, Decimal};
use crate::hub::Decimals;

/// How a value is scaled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scale {
    Price,
    Size,
    Fixed(u8),
}

/// A value before it is scaled, because the scale of prices and sizes comes with the definition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stat {
    pub(crate) key: KeyId,
    pub(crate) value: Decimal,
    pub(crate) scale: Scale,
}

impl Stat {
    pub(crate) fn scaled(self, decimals: Decimals) -> Option<(KeyId, i64)> {
        let places = match self.scale {
            Scale::Price => decimals.price,
            Scale::Size => decimals.qty,
            Scale::Fixed(places) => places,
        };
        Some((self.key, scaled(self.value, places)?))
    }
}
