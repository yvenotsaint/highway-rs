//! Signatures of requests and logins.

use std::fmt;

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use ring::hmac;
use ring::signature::Ed25519KeyPair;
use thiserror::Error;

use crate::secret::Secret;

/// The private key cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("not an Ed25519 key in PKCS#8 form")]
pub struct BadKey;

/// The kind of a key. Most exchanges want another encoding for each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    /// A secret that the exchange knows too.
    HmacSha256,
    /// A private key that the exchange never sees.
    Ed25519,
}

enum Key {
    Hmac(hmac::Key),
    Ed25519(Ed25519KeyPair),
}

/// Signs with the key of one login.
pub struct Signer(Key);

impl Signer {
    /// With the secret that the exchange gave.
    #[must_use]
    pub fn hmac_sha256(secret: &Secret) -> Self {
        let secret = secret.expose().as_bytes();
        Self(Key::Hmac(hmac::Key::new(hmac::HMAC_SHA256, secret)))
    }

    /// With a private key in PKCS#8 form, as binary data (DER).
    ///
    /// # Errors
    /// If it is something else.
    pub fn ed25519(pkcs8: &[u8]) -> Result<Self, BadKey> {
        // `openssl` leaves out the public key. "Unchecked" means that this is accepted.
        let pair = Ed25519KeyPair::from_pkcs8_maybe_unchecked(pkcs8).map_err(|_| BadKey)?;
        Ok(Self(Key::Ed25519(pair)))
    }

    /// The kind of the key.
    #[must_use]
    pub fn kind(&self) -> KeyKind {
        match self.0 {
            Key::Hmac(_) => KeyKind::HmacSha256,
            Key::Ed25519(_) => KeyKind::Ed25519,
        }
    }

    /// Sign `text`.
    pub fn sign(&self, text: &str) -> Signature {
        let text = text.as_bytes();
        Signature(match &self.0 {
            Key::Hmac(key) => hmac::sign(key, text).as_ref().to_vec(),
            Key::Ed25519(pair) => pair.sign(text).as_ref().to_vec(),
        })
    }
}

impl fmt::Debug for Signer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Signer").field(&self.kind()).finish()
    }
}

/// A signature. Its `Debug` shows nothing, because it is valid for some seconds.
#[must_use]
pub struct Signature(Vec<u8>);

impl Signature {
    /// In small hexadecimal digits.
    #[must_use]
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// In base64. In a query, `+`, `/` and `=` must be percent-encoded.
    #[must_use]
    pub fn to_base64(&self) -> String {
        STANDARD.encode(&self.0)
    }

    /// In base64 with `-` and `_`, and without `=` at the end.
    #[must_use]
    pub fn to_base64_url(&self) -> String {
        URL_SAFE_NO_PAD.encode(&self.0)
    }
}

impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The private key of test 1 in RFC 8032, 7.1, in the form that `openssl` writes.
    pub(crate) fn rfc_8032_key() -> Vec<u8> {
        let head = "302e020100300506032b657004220420";
        let seed = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
        let hex = format!("{head}{seed}");
        let digits = hex.as_bytes().chunks(2);
        digits
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    fn sign(secret: &str, text: &str) -> Signature {
        Signer::hmac_sha256(&Secret::from(secret.to_string())).sign(text)
    }

    /// All keys are invented. The signatures were computed with `openssl`.
    #[test]
    fn hexadecimal_signatures_are_as_binance_bybit_and_deribit_want_them() {
        let bybit = "INVENTEDsecret0000000000000000000001";
        for (secret, text, expected) in [
            (
                "INVENTEDSECRET0001",
                "recvWindow=5000&timestamp=1798700000000",
                "e11e43ac857937a401f353311bf8fdf53effd091e88a1b3d04b8780a99411179",
            ),
            (
                "INVENTEDSECRET0001",
                "apiKey=INVENTEDKEY0001&filter={\"e\":[\"balanceUpdate\",\"externalLockUpdate\",\
                 \"outboundAccountPosition\"]}&recvWindow=5000&timestamp=1798700000000",
                "7b9cbd4a45471f0b115c9052507648dd89a86bf7e65a0c11bb029b816a1e4123",
            ),
            (
                bybit,
                "1798550000000INVENTEDkey0000015000accountType=UNIFIED",
                "823d0e4351ee687fa46aff06e308100f52ee152d576044b4fa2912c83c5ca42f",
            ),
            (
                bybit,
                "GET/realtime1798550010000",
                "55abff6df6025039f6f3551ff6fbd8195724b688927fe48e3a98f1bf41bc6766",
            ),
            (
                "INVENTED-SECRET-0001",
                "1798560000000\nk3v9q2xw\n",
                "b03cdfd29bc3683664270833f8f32491878d7eac1387c059bd8ff1597c02c3d8",
            ),
        ] {
            assert_eq!(sign(secret, text).to_hex(), expected, "{text}");
        }
    }

    #[test]
    fn base64_signatures_are_as_okx_and_bitget_want_them() {
        let okx = "EXAMPLESECRET000";
        let bitget = "INVENTEDsecret0000000000000000000001";
        for (secret, text, expected) in [
            (
                okx,
                "1798545600GET/users/self/verify",
                "bu71KaMBeHKkzfTMVoha4h+dgtEPDrjsvCiUVZF/bIU=",
            ),
            (
                okx,
                "2026-12-29T12:00:00.000ZGET/api/v5/account/balance?ccy=BTC,USDT",
                "DngkCOcTMjL06sDZ8sWh2J1jrGjJwJRQG7Th4XOnhd0=",
            ),
            (
                bitget,
                "1798550000000GET/api/v3/position/current-position?category=USDT-FUTURES",
                "OTWFEjSbJ41xSQrjEOndw0UPeWwUKVZlIymqF9S5v+s=",
            ),
            (
                bitget,
                "1798550000000GET/api/v3/account/assets",
                "NqvpVLAdooflc+szxRfoHE1o6Gu7yra6ld8TVjxpkr4=",
            ),
            (
                bitget,
                "1798550000000GET/user/verify",
                "BIkiwsVMGczTZ8sH5sq5CSpS3v54IYiQLqDELdUV4Nw=",
            ),
        ] {
            assert_eq!(sign(secret, text).to_base64(), expected, "{text}");
        }
    }

    #[test]
    fn an_ed25519_key_signs_as_in_rfc_8032() {
        let signer = Signer::ed25519(&rfc_8032_key()).unwrap();
        assert_eq!(signer.kind(), KeyKind::Ed25519);
        let signature = signer.sign("");
        assert_eq!(
            signature.to_hex(),
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555\
             fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        );
        assert_eq!(signature.to_base64().len(), 88);
        let url = signature.to_base64_url();
        assert_eq!(url.len(), 86);
        assert!(!url.contains(['+', '/', '=']));
        assert_eq!(Signer::ed25519(b"something else").unwrap_err(), BadKey);
    }

    #[test]
    fn debug_shows_no_signature() {
        let secret = Secret::from("INVENTED".to_string());
        let signer = Signer::hmac_sha256(&secret);
        assert_eq!(format!("{signer:?}"), "Signer(HmacSha256)");
        assert_eq!(format!("{:?}", signer.sign("text")), "***");
    }
}
