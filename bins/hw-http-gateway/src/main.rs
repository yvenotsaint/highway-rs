#![forbid(unsafe_code)]

//! `hw-http-gateway`: HTTP/JSON LVC, Catalog, Contrib proxy, and Built-in Live
//! Explorer UI for MAVR Highway (`hw-core`).
//!
//! Powers:
//!   - Google Sheets (`HighwaySheets.gs`: `=HW_GET`, `=HW_CATALOG`, `=HW_NEXT_FUNDING_UTC`, manual contrib)
//!   - Windows Desktop / Excel Context Explorer (`HighwayExplorer`)
//!   - `internal-funding-engine` (`HIGHWAY_RATE_URL` -> `GET /v1/lvc?path=...&key=...`)
//!   - Any browser (`GET /` serves the live Highway Explorer UI)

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

mod access;
mod admin;
mod api;
mod cache;
mod contrib;
mod format;
mod http;
mod query;
mod server;
mod subscriber;
mod topics;

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use anyhow::{bail, ensure, Context, Result};
use clap::Parser;

use crate::access::Gate;
use crate::admin::Admin;
use crate::api::Api;

#[derive(Parser, Debug)]
#[command(
    name = "hw-http-gateway",
    about = "HTTP/JSON LVC, Catalog & Explorer gateway for hw-core"
)]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:7400")]
    hw_addr: String,
    #[arg(long, default_value = "dev")]
    hw_token: String,
    #[arg(long, default_value = "127.0.0.1:7490")]
    http_bind: String,
    /// Optional contrib adapter TCP address for POST /v1/contrib proxy.
    #[arg(long, default_value = "127.0.0.1:7480")]
    contrib_addr: String,
    /// Optional bearer token required on HTTP requests (empty = open). Other users of the
    /// computer can see it in the list of processes; `--api-token-file` avoids that.
    #[arg(long, default_value = "")]
    api_token: String,
    /// File with the bearer token, instead of `--api-token`.
    #[arg(long, conflicts_with = "api_token")]
    api_token_file: Option<PathBuf>,
    /// Users, groups and what each of them sees. Every request then needs the token of a user,
    /// unless the file has `[anonymous]`. A change of the file holds from the next request.
    #[arg(long, conflicts_with_all = ["api_token", "api_token_file"])]
    access_file: Option<PathBuf>,
    /// Address of a second listener for the page and API that change the access file, such as
    /// `127.0.0.1:7493`. Off without it. Only the tokens of admins are let in.
    #[arg(long, requires = "access_file")]
    admin_bind: Option<String>,
    /// Web page that may use the gateway from another address, such as
    /// `https://example.org`, or `*` for all. Without it only the built-in page may.
    #[arg(long)]
    allow_origin: Option<String>,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let gate = gate(
        cli.access_file.as_deref(),
        cli.api_token_file.as_deref(),
        cli.api_token,
    )?;
    let is_protected = !matches!(&gate, Gate::Token(token) if token.is_empty());
    let shared = match &gate {
        Gate::Rules(shared) => Some(Arc::clone(shared)),
        Gate::Token(_) => None,
    };
    let api = Arc::new(Api::new(cli.contrib_addr, gate, cli.allow_origin));
    let subscriber = Arc::clone(&api);
    let (hw_addr, hw_token) = (cli.hw_addr.clone(), cli.hw_token);
    thread::spawn(move || subscriber::run(&hw_addr, &hw_token, subscriber.cache()));

    let listener = TcpListener::bind(&cli.http_bind)
        .with_context(|| format!("bind HTTP {}", cli.http_bind))?;
    if !is_protected && !listener.local_addr()?.ip().is_loopback() {
        eprintln!("[hw-http-gateway] WARNING: open to the network without --access-file, --api-token-file or --api-token");
    }
    // Bound before the first line, so that a failure stops the start.
    let admin = match (&cli.admin_bind, cli.access_file, shared) {
        (Some(bind), Some(file), Some(shared)) => {
            Some(Admin::bind(bind, file, shared, Arc::clone(&api))?)
        }
        (None, _, _) => None,
        (Some(_), _, _) => bail!("--admin-bind needs --access-file"),
    };
    eprintln!(
        "[hw-http-gateway] listening on http://{} (hw-core={})",
        listener.local_addr().context("HTTP address")?,
        cli.hw_addr
    );
    if let Some(admin) = admin {
        admin.start()?;
    }
    server::run(&listener, &api);
    Ok(())
}

/// How requests are let in: by the access file, or by the one token.
fn gate(access_file: Option<&Path>, token_file: Option<&Path>, token: String) -> Result<Gate> {
    if let Some(path) = access_file {
        let shared =
            access::follow(path).with_context(|| format!("access file {}", path.display()))?;
        return Ok(Gate::Rules(shared));
    }
    let token = match token_file {
        Some(path) => read_token(path)?,
        None => token,
    };
    Ok(Gate::Token(token))
}

/// The token in a file, without the white space around it. An empty one would leave the
/// gateway open.
fn read_token(path: &Path) -> Result<String> {
    let text =
        fs::read_to_string(path).with_context(|| format!("API token file {}", path.display()))?;
    if let Some(exposure) = hw_access::exposure_of_token_file(path) {
        eprintln!("[hw-http-gateway] WARNING: the API token file: {exposure}");
    }
    let token = text.trim();
    ensure!(
        !token.is_empty(),
        "the API token file {} is empty",
        path.display()
    );
    Ok(token.to_string())
}
