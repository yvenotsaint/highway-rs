#![forbid(unsafe_code)]

//! `hw-moex-asts-password`: changes the password of a MOEX ASTS Bridge login, which the exchange
//! asks for before the first use of a new login.
//!
//! It logs in with the password of the configuration, sends the change once, logs out, and logs in
//! with the new password to prove that it works. It repeats nothing, because repeated wrong logins
//! can lock an account.
//!
//! It has not changed a real password yet. It was tested with a stand-in for the library, and with
//! the real library and bridge program up to the login.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;

use anyhow::{ensure, Context, Result};
use clap::Parser;
use hw_adapter_moex_asts::{config, SessionConfig};
use hw_mtesrl::{Library, PasswordError};
use serde::Deserialize;

/// The exchange's interface has room for more, but a login takes no longer password.
const MAX_LENGTH: usize = 8;
/// The new password counts, or may count. Do not simply run the program again then.
const CHECK_BY_HAND: u8 = 3;

/// Change the password of a MOEX ASTS Bridge login.
///
/// Stop every program that uses this login first. Exit code 0: changed and proven by a login.
/// 1 or 2: not changed. 3: changed or perhaps changed, read the message and do not run it again.
#[derive(Parser, Debug)]
#[command(name = "hw-moex-asts-password")]
struct Cli {
    /// TOML file of one of the MOEX ASTS adapters. Its [session] has the login and the current
    /// password.
    #[arg(long)]
    config: PathBuf,
    /// File that holds only the new password.
    #[arg(long)]
    new_password_file: PathBuf,
}

/// The adapters' own settings are of no interest here.
#[derive(Debug, Deserialize)]
struct Config {
    session: SessionConfig,
}

enum Outcome {
    Changed,
    /// Somebody has to find out or repair something. The text says what.
    CheckByHand(String),
}

fn main() -> ExitCode {
    match run(&Cli::parse()) {
        Ok(Outcome::Changed) => {
            println!("The password is changed, and a login with the new one works.");
            println!("Now store it where the adapters read it, before you start them.");
            ExitCode::SUCCESS
        }
        Ok(Outcome::CheckByHand(problem)) => {
            eprintln!("{problem}");
            ExitCode::from(CHECK_BY_HAND)
        }
        Err(error) => {
            eprintln!("The password was not changed: {error:#}");
            ExitCode::FAILURE
        }
    }
}

/// An error means that the old password still counts.
fn run(cli: &Cli) -> Result<Outcome> {
    let Config { mut session } = config::read(&cli.config)?;
    session.forbid_logging();
    let current = session.password()?;
    let new = config::read_password(&cli.new_password_file)?;
    check(&current, &new)?;
    let with_current = session.connect_params_with(&current)?;
    let with_new = session.connect_params_with(&new)?;

    let library = Library::load(&session.library)?;
    println!("client library: {}", library.version());
    let answer = {
        let mut connection = library
            .connect(&with_current)
            .context("login with the current password")?;
        connection.change_password(&current, &new)
        // Logs out here. The exchange allows one session per login.
    };
    match answer {
        Ok(text) => println!("answer of the exchange: {text}"),
        Err(PasswordError::NotChanged(error)) => return Err(error.into()),
        Err(PasswordError::Unknown(error)) => {
            return Ok(Outcome::CheckByHand(format!(
                "It is not known whether the password was changed: {error}\n\
                 Keep both passwords. Try one login with the new one. If the exchange refuses it, \
                 try the old one once, or ask the exchange. Do not try more often than that."
            )));
        }
    }
    Ok(prove(&library, &with_new))
}

/// Log in with the new password, once.
fn prove(library: &Rc<Library>, with_new: &hw_mtesrl::ConnectParams) -> Outcome {
    match library.connect(with_new) {
        Ok(_) => Outcome::Changed,
        Err(error) => Outcome::CheckByHand(format!(
            "The exchange has accepted the new password, but the login with it failed: {error}\n\
             The old password no longer counts. Store the new one, find the reason, and do not try \
             again and again, because that can lock the login."
        )),
    }
}

/// Refuse a password that would be cut off or could not be entered again.
fn check(current: &str, new: &str) -> Result<()> {
    ensure!(!new.is_empty(), "the new password is empty");
    ensure!(
        new.len() <= MAX_LENGTH,
        "the new password is longer than {MAX_LENGTH} characters, which can lock you out"
    );
    ensure!(
        new.bytes().all(|byte| byte.is_ascii_graphic()),
        "the new password may only have the ASCII letters, digits and signs, without blanks"
    );
    ensure!(new != current, "the new password is the current one");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unusable_password_is_refused_without_naming_it() {
        assert!(check("old", "Abcd123!").is_ok());
        for new in [
            "",
            "Abcd1234!",
            "Ab 123",
            "Ab123\n",
            "\u{43f}\u{430}1A",
            "old",
        ] {
            let error = check("old", new).unwrap_err().to_string();
            assert!(new.is_empty() || new == "old" || !error.contains(new));
        }
    }
}
