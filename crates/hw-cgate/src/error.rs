use std::path::PathBuf;

use thiserror::Error;

/// Settings are never part of a message, because they can hold the access key.
#[derive(Debug, Error)]
pub enum Error {
    #[error("cannot load the CGate library {path}: {source}")]
    Load {
        path: PathBuf,
        source: libloading::Error,
    },
    #[error("the CGate library has no function {name}: {source}")]
    Symbol {
        name: &'static str,
        source: libloading::Error,
    },
    #[error("this process already has an open CGate environment")]
    EnvironmentInUse,
    #[error("the settings for {function} contain a NUL byte")]
    Settings { function: &'static str },
    #[error("{function} failed: {} (code {code:#x})", describe(function, *code))]
    Call { function: &'static str, code: u32 },
    #[error("{function} returned no object")]
    NullHandle { function: &'static str },
    #[error("the library reports the unknown state {0}")]
    UnknownState(u32),
}

pub(crate) const OK: u32 = 0;
/// The function that opens a connection to the router.
const OPEN: &str = "cg_conn_open";
pub(crate) const INTERNAL: u32 = 0x2_0000;
pub(crate) const TIMED_OUT: u32 = 0x2_0003;

fn describe(function: &str, code: u32) -> &'static str {
    match code {
        // What the real library means by these two when it opens a connection.
        0x2_0001 if function == OPEN => "the router does not answer, or a setting is wrong",
        0x2_0002 if function == OPEN => {
            "the router is not logged in to the exchange, or the exchange refuses the access key"
        }
        INTERNAL => "internal error",
        0x2_0001 => "invalid argument",
        0x2_0002 => "not supported",
        TIMED_OUT => "timed out",
        0x2_0004 => "more data",
        0x2_0005 => "wrong state for this call",
        0x2_0006 => "duplicate id",
        0x2_0007 => "buffer too small",
        0x2_0008 => "overflow",
        0x2_0009 => "underflow",
        0x2_000A => "end of data",
        _ => "unknown error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_call_names_the_function_and_the_reason() {
        let error = Error::Call {
            function: "cg_conn_open",
            code: 0x2_0005,
        };
        assert_eq!(
            error.to_string(),
            "cg_conn_open failed: wrong state for this call (code 0x20005)"
        );
        let text = |function| {
            let code = 0x2_0002;
            Error::Call { function, code }.to_string()
        };
        assert!(text("cg_conn_open").contains("not logged in"));
        assert!(text("cg_lsn_open").contains("not supported"));
    }
}
