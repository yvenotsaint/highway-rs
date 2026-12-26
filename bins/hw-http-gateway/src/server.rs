//! Accepts connections and answers each on a thread of its own.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::api::Api;
use crate::http::{discard_rest, read_request};

/// Connections served at the same time.
const MAX_CONNECTIONS: usize = 256;

pub(crate) fn run(listener: &TcpListener, api: &Arc<Api>) {
    // Each connection holds a clone, so the count says how many are open.
    let open = Arc::new(());
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(e) => {
                eprintln!("[hw-http-gateway] accept failed: {e}");
                // Without open file handles left, the next attempt fails at once.
                thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        if Arc::strong_count(&open) > MAX_CONNECTIONS {
            eprintln!("[hw-http-gateway] {MAX_CONNECTIONS} connections open, closing a new one");
            continue;
        }
        let (api, slot) = (Arc::clone(api), Arc::clone(&open));
        let spawned = thread::Builder::new().spawn(move || {
            serve(stream, &api);
            drop(slot);
        });
        if let Err(e) = spawned {
            eprintln!("[hw-http-gateway] no thread for a connection: {e}");
        }
    }
}

fn serve(mut stream: TcpStream, api: &Api) {
    let (response, complete) = match read_request(&mut stream) {
        Ok(request) => (Some(api.handle(&request)), true),
        Err(refusal) => (refusal.response(), false),
    };
    let sent = response.is_some_and(|r| r.send(&mut stream, api.allow_origin()).is_ok());
    if sent && !complete {
        discard_rest(&mut stream);
    }
}
