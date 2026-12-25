#![forbid(unsafe_code)]

//! Bounds-checked reading of the library's binary replies.

use crate::error::DecodeError;

pub(crate) struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, at: 0 }
    }

    pub(crate) fn error(&self, problem: &'static str) -> DecodeError {
        let offset = self.at;
        DecodeError { offset, problem }
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let bytes = self
            .data
            .split_at_checked(len)
            .ok_or_else(|| self.error("the reply ends too early"))?;
        self.at = self.at.saturating_add(len);
        self.data = bytes.1;
        Ok(bytes.0)
    }

    pub(crate) fn starts_with(&self, byte: u8) -> bool {
        self.data.first() == Some(&byte)
    }

    pub(crate) fn byte(&mut self) -> Result<u8, DecodeError> {
        let bytes = self.take(1)?;
        bytes
            .first()
            .copied()
            .ok_or_else(|| self.error("the reply ends too early"))
    }

    pub(crate) fn int(&mut self) -> Result<i32, DecodeError> {
        let bytes = self.take(4)?;
        <[u8; 4]>::try_from(bytes)
            .map(i32::from_le_bytes)
            .map_err(|_| self.error("the reply ends too early"))
    }

    pub(crate) fn length(&mut self) -> Result<usize, DecodeError> {
        let value = self.int()?;
        usize::try_from(value).map_err(|_| self.error("a length is negative"))
    }

    /// A number of items that take at least `item_size` bytes each. A count that cannot fit
    /// into the rest of the reply is refused before anything is allocated for it.
    pub(crate) fn count(&mut self, item_size: usize) -> Result<usize, DecodeError> {
        let count = self.length()?;
        if count.saturating_mul(item_size) > self.data.len() {
            return Err(self.error("a count does not fit into the reply"));
        }
        Ok(count)
    }

    pub(crate) fn string(&mut self) -> Result<&'a [u8], DecodeError> {
        let len = self.length()?;
        self.take(len)
    }

    /// The reply must end here.
    pub(crate) fn finish(&self) -> Result<(), DecodeError> {
        if self.data.is_empty() {
            Ok(())
        } else {
            Err(self.error("the reply has extra bytes"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_are_checked_against_the_reply() {
        assert_eq!(Reader::new(b"\x02\0\0\0ab").string().unwrap(), b"ab");
        for bad in [&b"\x03\0\0\0ab"[..], b"\xff\xff\xff\xff", b"\x01\0\0"] {
            assert!(Reader::new(bad).string().is_err());
        }
        assert_eq!(Reader::new(b"\x02\0\0\0abcd").count(2).unwrap(), 2);
        let mut reader = Reader::new(b"\x02\0\0\0abc");
        let error = reader.count(2).unwrap_err();
        assert_eq!(error.offset, 4);
        assert!(reader.finish().is_err());
    }
}
