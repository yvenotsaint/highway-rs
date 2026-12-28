//! The whole program with a made-up gateway, with files, and with the real `hw-core`.

#![cfg(unix)]

#[path = "../support/gateway.rs"]
mod gateway;
mod hub;
mod live;
#[path = "../support/program.rs"]
mod program;
#[path = "../support/records.rs"]
mod records;
mod replay;
#[path = "../support/store.rs"]
mod store;
