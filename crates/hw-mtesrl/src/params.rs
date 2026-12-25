#![forbid(unsafe_code)]

//! The parameters of a connection.

use std::ffi::{CStr, CString};
use std::fmt;

use crate::error::Error;

/// Checked `NAME=value` lines for [`crate::Library::connect`]. Printing it shows no values,
/// because one of them is the password.
pub struct ConnectParams(CString);

impl ConnectParams {
    pub fn new<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<Self, Error> {
        let mut text = String::new();
        for (name, value) in pairs {
            let is_name = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'.';
            if name.is_empty() || !name.bytes().all(is_name) {
                let problem = format!("connection parameter {name:?} is not a valid name");
                return Err(Error::Params(problem));
            }
            // A line break would add a parameter of its own.
            if !value.bytes().all(|byte| matches!(byte, b' '..=b'~')) {
                let problem = format!("connection parameter {name}: only printable ASCII");
                return Err(Error::Params(problem));
            }
            for part in [name, "=", value, "\r\n"] {
                text.push_str(part);
            }
        }
        CString::new(text)
            .map(Self)
            .map_err(|_| Error::Params("a connection parameter has a NUL".into()))
    }

    pub(crate) fn as_c_str(&self) -> &CStr {
        &self.0
    }
}

impl fmt::Debug for ConnectParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConnectParams(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_cannot_add_a_parameter_and_is_never_printed() {
        let params = ConnectParams::new([("USERID", "U1"), ("PASSWORD", "p w=1")]).unwrap();
        assert_eq!(
            params.as_c_str().to_str().unwrap(),
            "USERID=U1\r\nPASSWORD=p w=1\r\n"
        );
        assert!(!format!("{params:?}").contains("p w"));
        for (name, value) in [("A", "x\r\nB=1"), ("A", "x\0"), ("A B", "x"), ("", "x")] {
            let error = ConnectParams::new([(name, value)]).unwrap_err().to_string();
            assert!(!error.contains("x\r"), "{error}");
        }
    }
}
