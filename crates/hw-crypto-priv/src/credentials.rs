//! The key of one login.

use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use nix::unistd::geteuid;
use serde::Deserialize;
use thiserror::Error;
use zeroize::Zeroizing;

use crate::secret::Secret;
use crate::settings::{Exchange, KeySource};
use crate::sign::{BadKey, Signer};
use crate::text::line_of;

/// Rights of the group and of others.
const FOREIGN_RIGHTS: u32 = 0o077;
/// Far more than any key.
const LONGEST_FILE: u64 = 64 * 1024;

/// Why a login has no key. No text quotes a file or a variable.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CredentialsError {
    /// A file is missing or cannot be read.
    #[error("cannot read the key file {}", path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// What the system reports.
        source: io::Error,
    },
    /// It is a directory or a device, or too long.
    #[error("{} is not a key file", path.display())]
    NotAKeyFile {
        /// The file.
        path: PathBuf,
    },
    /// Somebody else owns the file, or may use it.
    #[error(
        "the key file {} must belong to the user that runs this program, and nobody else may \
         have rights to it: chmod 600",
        path.display()
    )]
    Unprotected {
        /// The file.
        path: PathBuf,
    },
    /// The file is not TOML, or a field is missing, unknown or not a text.
    #[error(
        "key file {}, line {line}: not readable; it has the texts key and secret, or key and \
         private_key_file, and passphrase if the exchange has one",
        path.display()
    )]
    Syntax {
        /// The file.
        path: PathBuf,
        /// Where the parser stopped. 1 if it does not say.
        line: usize,
    },
    /// The private key is in another form, encrypted, or of another kind.
    #[error("{} has no unencrypted Ed25519 key in PKCS#8 form (PEM)", path.display())]
    BadPrivateKey {
        /// The file.
        path: PathBuf,
    },
    /// There must be either a secret or a private key.
    #[error("the login needs either a secret or a private key")]
    NoSingleSecret,
    /// The exchange takes no Ed25519 keys here.
    #[error("this exchange takes a secret, not a private key")]
    NoPrivateKeys,
    /// The passphrase is missing, or there is one that the exchange does not know.
    #[error("a passphrase is missing, or the exchange has none")]
    Passphrase,
    /// It is empty, or has a line break, a letter that is not ASCII, or a space at an end.
    #[error("{0} is empty or has characters that no key has")]
    Unclean(&'static str),
}

/// What a login needs to prove who it is.
#[derive(Debug)]
pub struct Credentials {
    key: Secret,
    signer: Signer,
    passphrase: Option<Secret>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Parts {
    key: Option<Secret>,
    secret: Option<Secret>,
    private_key_file: Option<PathBuf>,
    passphrase: Option<Secret>,
}

impl Credentials {
    /// Read the key of a login. From the environment it takes `HW_<EXCHANGE>_KEY`, `_SECRET`
    /// or `_PRIVATE_KEY_FILE`, and `_PASSPHRASE`.
    ///
    /// # Errors
    /// If anything is missing or unclear, or if somebody else can read a file.
    pub fn load(source: &KeySource, exchange: &Exchange) -> Result<Self, CredentialsError> {
        let parts = match source {
            KeySource::File(path) => read_parts(path)?,
            KeySource::Environment => {
                let prefix = format!("HW_{}", exchange.name.to_ascii_uppercase());
                parts_from(|part| std::env::var(format!("{prefix}_{part}")))?
            }
        };
        Self::new(parts, exchange)
    }

    fn new(parts: Parts, exchange: &Exchange) -> Result<Self, CredentialsError> {
        let key = clean(parts.key, "the key")?.ok_or(CredentialsError::Unclean("the key"))?;
        let passphrase = clean(parts.passphrase, "the passphrase")?;
        if passphrase.is_some() != exchange.has_passphrase {
            return Err(CredentialsError::Passphrase);
        }
        let signer = match (clean(parts.secret, "the secret")?, parts.private_key_file) {
            (Some(secret), None) => Signer::hmac_sha256(&secret),
            (None, Some(_)) if !exchange.has_ed25519 => {
                return Err(CredentialsError::NoPrivateKeys);
            }
            (None, Some(path)) => read_private_key(path)?,
            (None, None) | (Some(_), Some(_)) => return Err(CredentialsError::NoSingleSecret),
        };
        Ok(Self {
            key,
            signer,
            passphrase,
        })
    }

    /// The name of the key at the exchange. It is sent with every request.
    #[must_use]
    pub fn key(&self) -> &Secret {
        &self.key
    }

    /// Signs with the secret.
    #[must_use]
    pub fn signer(&self) -> &Signer {
        &self.signer
    }

    /// Always there if the exchange has one.
    #[must_use]
    pub fn passphrase(&self) -> Option<&Secret> {
        self.passphrase.as_ref()
    }
}

fn clean(part: Option<Secret>, name: &'static str) -> Result<Option<Secret>, CredentialsError> {
    match part {
        Some(secret) if !secret.is_clean() => Err(CredentialsError::Unclean(name)),
        part => Ok(part),
    }
}

/// `variable` gives the value for the end of a name.
fn parts_from(
    variable: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Parts, CredentialsError> {
    let part = |end, name| match variable(end) {
        Ok(text) => Ok(Some(text)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(CredentialsError::Unclean(name)),
    };
    Ok(Parts {
        key: part("KEY", "the key")?.map(Secret::from),
        secret: part("SECRET", "the secret")?.map(Secret::from),
        private_key_file: part("PRIVATE_KEY_FILE", "the name of the file")?.map(PathBuf::from),
        passphrase: part("PASSPHRASE", "the passphrase")?.map(Secret::from),
    })
}

fn read_parts(path: &Path) -> Result<Parts, CredentialsError> {
    let text = read_protected(path)?;
    toml::from_str(&text).map_err(|e| CredentialsError::Syntax {
        path: path.to_path_buf(),
        line: line_of(&text, &e),
    })
}

fn read_private_key(path: PathBuf) -> Result<Signer, CredentialsError> {
    let text = read_protected(&path)?;
    let signer = pkcs8_of(&text).and_then(|pkcs8| Signer::ed25519(&pkcs8));
    signer.map_err(|BadKey| CredentialsError::BadPrivateKey { path })
}

/// The binary form of a key in PEM form.
fn pkcs8_of(pem: &str) -> Result<Zeroizing<Vec<u8>>, BadKey> {
    let body = pem
        .trim()
        .strip_prefix("-----BEGIN PRIVATE KEY-----")
        .and_then(|rest| rest.strip_suffix("-----END PRIVATE KEY-----"))
        .ok_or(BadKey)?;
    let base64: Zeroizing<String> = Zeroizing::new(body.split_whitespace().collect());
    let pkcs8 = STANDARD.decode(base64.as_bytes()).map_err(|_| BadKey)?;
    Ok(Zeroizing::new(pkcs8))
}

/// Read a file that only the user of this program can read. The opened file is checked, not the
/// name, which could be moved to another file in between.
fn read_protected(path: &Path) -> Result<Zeroizing<String>, CredentialsError> {
    let failed = |source| CredentialsError::Read {
        path: path.to_path_buf(),
        source,
    };
    let file = File::open(path).map_err(failed)?;
    let metadata = file.metadata().map_err(failed)?;
    if !metadata.is_file() || metadata.len() > LONGEST_FILE {
        let path = path.to_path_buf();
        return Err(CredentialsError::NotAKeyFile { path });
    }
    if metadata.uid() != geteuid().as_raw() || metadata.mode() & FOREIGN_RIGHTS != 0 {
        let path = path.to_path_buf();
        return Err(CredentialsError::Unprotected { path });
    }
    // With all the room from the start, a growing text leaves no copies behind.
    let room = usize::try_from(LONGEST_FILE).unwrap_or_default();
    let mut text = Zeroizing::new(String::with_capacity(room));
    file.take(LONGEST_FILE)
        .read_to_string(&mut text)
        .map_err(failed)?;
    Ok(text)
}

#[cfg(test)]
mod tests {
    use std::env::VarError;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::sign::tests::rfc_8032_key;
    use crate::sign::KeyKind;

    const PLAIN: Exchange = Exchange {
        name: "invented",
        account_mark: "IV_",
        regions: &["global"],
        has_passphrase: false,
        has_ed25519: true,
    };
    const WITH_PASSPHRASE: Exchange = Exchange {
        has_passphrase: true,
        has_ed25519: false,
        ..PLAIN
    };

    struct Folder(PathBuf);

    impl Folder {
        fn new(name: &str) -> Self {
            let folder = format!("hw-credentials-{name}-{}", std::process::id());
            let folder = std::env::temp_dir().join(folder);
            fs::create_dir_all(&folder).unwrap();
            Self(folder)
        }

        fn write(&self, name: &str, text: &str, mode: u32) -> PathBuf {
            let path = self.0.join(name);
            fs::write(&path, text).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            path
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    fn load(path: &Path, exchange: &Exchange) -> Result<Credentials, CredentialsError> {
        Credentials::load(&KeySource::File(path.to_path_buf()), exchange)
    }

    #[test]
    fn a_key_file_has_a_secret_and_a_passphrase_if_there_is_one() {
        let folder = Folder::new("secret");
        let text = "key = \"K-1\"\nsecret = \"S-1\"\n";
        let path = folder.write("plain.toml", text, 0o600);
        let plain = load(&path, &PLAIN).unwrap();
        assert_eq!(plain.key().expose(), "K-1");
        assert_eq!(plain.signer().kind(), KeyKind::HmacSha256);
        assert!(plain.passphrase().is_none());
        let refused = load(&path, &WITH_PASSPHRASE).unwrap_err();
        assert!(matches!(refused, CredentialsError::Passphrase));

        let text = format!("{text}passphrase = \"P 1\"\n");
        let path = folder.write("passphrase.toml", &text, 0o400);
        let with = load(&path, &WITH_PASSPHRASE).unwrap();
        assert_eq!(with.passphrase().unwrap().expose(), "P 1");
        let shown = format!("{with:?}");
        for hidden in ["K-1", "S-1", "P 1"] {
            assert!(!shown.contains(hidden), "{shown}");
        }
        let refused = load(&path, &PLAIN).unwrap_err();
        assert!(matches!(refused, CredentialsError::Passphrase));
    }

    #[test]
    fn a_file_that_others_can_use_is_refused() {
        let folder = Folder::new("rights");
        let text = "key = \"K-1\"\nsecret = \"S-1\"\n";
        for mode in [0o640, 0o604, 0o620, 0o602, 0o610, 0o644] {
            let path = folder.write("open.toml", text, mode);
            let refused = load(&path, &PLAIN).unwrap_err();
            let is_right = matches!(refused, CredentialsError::Unprotected { .. });
            assert!(is_right, "{mode:o}: {refused}");
        }
        // A link does not hide the rights of the file behind it.
        let link = folder.0.join("link.toml");
        std::os::unix::fs::symlink(folder.0.join("open.toml"), &link).unwrap();
        let refused = load(&link, &PLAIN).unwrap_err();
        assert!(matches!(refused, CredentialsError::Unprotected { .. }));

        let refused = load(&folder.0, &PLAIN).unwrap_err();
        assert!(matches!(refused, CredentialsError::NotAKeyFile { .. }));
        let refused = load(&folder.0.join("missing"), &PLAIN).unwrap_err();
        assert!(matches!(refused, CredentialsError::Read { .. }));
    }

    #[test]
    fn mistakes_are_named_without_quoting_the_file() {
        let folder = Folder::new("mistakes");
        for (text, expected) in [
            ("key = \"HIDDEN\"\nsecret = HIDDEN\n", "line 2"),
            ("key = \"HIDDEN\"\nHIDDEN = \"HIDDEN\"\n", "line 2"),
            ("key = \"HIDDEN\"\n", "either a secret or a private key"),
            ("secret = \"HIDDEN\"\n", "the key is empty"),
            (
                "key = \"HIDDEN\"\nsecret = \" HIDDEN\"\n",
                "the secret is empty",
            ),
            (
                "key = \"HIDDEN\\n\"\nsecret = \"HIDDEN\"\n",
                "the key is empty",
            ),
            (
                "key = \"HIDDEN\"\nsecret = \"HIDDEN\"\nprivate_key_file = \"x\"\n",
                "either a secret or a private key",
            ),
        ] {
            let path = folder.write("bad.toml", text, 0o600);
            let refused = load(&path, &PLAIN).unwrap_err();
            for shown in [refused.to_string(), format!("{refused:?}")] {
                assert!(!shown.contains("HIDDEN"), "{shown}");
            }
            assert!(refused.to_string().contains(expected), "{refused}");
        }
    }

    #[test]
    fn a_private_key_is_a_protected_file_of_its_own() {
        let folder = Folder::new("ed25519");
        let label = "PRIVATE KEY";
        let base64 = STANDARD.encode(rfc_8032_key());
        let pem = format!("-----BEGIN {label}-----\n{base64}\n-----END {label}-----\n");
        let private = folder.write("private.pem", &pem, 0o600);
        let text = format!("key = \"K-1\"\nprivate_key_file = {private:?}\n");
        let path = folder.write("key.toml", &text, 0o600);
        assert_eq!(
            load(&path, &PLAIN).unwrap().signer().kind(),
            KeyKind::Ed25519
        );
        let no_ed25519 = Exchange {
            has_ed25519: false,
            ..PLAIN
        };
        let refused = load(&path, &no_ed25519).unwrap_err();
        assert!(matches!(refused, CredentialsError::NoPrivateKeys));

        folder.write("private.pem", &pem, 0o644);
        let refused = load(&path, &PLAIN).unwrap_err();
        assert!(matches!(refused, CredentialsError::Unprotected { .. }));
        for bad in [pem.replace(label, "ENCRYPTED PRIVATE KEY"), String::new()] {
            folder.write("private.pem", &bad, 0o600);
            let refused = load(&path, &PLAIN).unwrap_err();
            assert!(matches!(refused, CredentialsError::BadPrivateKey { .. }));
        }
    }

    #[test]
    fn the_environment_has_the_same_parts() {
        let parts = parts_from(|name| match name {
            "KEY" => Ok("K-1".to_string()),
            "SECRET" => Ok("S-1".to_string()),
            _ => Err(VarError::NotPresent),
        });
        let credentials = Credentials::new(parts.unwrap(), &PLAIN).unwrap();
        assert_eq!(credentials.key().expose(), "K-1");
        let refused = parts_from(|_| Err(VarError::NotUnicode("HIDDEN".into())));
        let refused = format!("{:?}", refused.err().unwrap());
        assert!(!refused.contains("HIDDEN"), "{refused}");
    }
}
