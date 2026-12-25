//! The fields that every message starts with, read without decoding the message.

use hw_fast::{decode_pmap, decode_unsigned_stop_bit};

use crate::fields::sending_time_ns;

/// The SPECTRA message that sets the next packet number.
pub(crate) const SEQUENCE_RESET: u32 = 7;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) template: Option<u32>,
    pub(crate) sent_ns: Option<u64>,
    /// Of a message that sets the next packet number.
    pub(crate) new_seq: Option<u32>,
}

impl Header {
    pub(crate) fn read(body: &[u8]) -> Self {
        let mut head = Self::default();
        let Ok((_, _, mut at)) = decode_pmap(body) else {
            return head;
        };
        let mut next = || {
            let (value, len) = decode_unsigned_stop_bit(body.get(at..)?).ok()?;
            at = at.saturating_add(len);
            Some(value)
        };
        if has_template_id(body) {
            head.template = next().and_then(|id| u32::try_from(id).ok());
        }
        let _msg_seq_num = next();
        head.sent_ns = next().and_then(sending_time_ns);
        if head.template == Some(SEQUENCE_RESET) {
            head.new_seq = next().and_then(|seq| u32::try_from(seq).ok());
        }
        head
    }
}

/// SPECTRA leaves out the template id if it is the same as in the packet before.
pub(crate) fn has_template_id(body: &[u8]) -> bool {
    body.first().is_some_and(|first| first & 0x40 != 0)
}
