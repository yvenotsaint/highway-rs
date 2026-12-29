//! Accepts connections and answers each on a thread of its own.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::http::{discard_rest, read_request, Request, Response};

/// Connections served at the same time, on each listener.
const MAX_CONNECTIONS: usize = 256;

/// The routes of one listener.
pub(crate) trait Service: Send + Sync + 'static {
    fn answer(&self, request: &Request) -> Response;

    /// Changes every response, also one to a request that could not be read.
    fn finish(&self, response: Response) -> Response {
        response
    }

    /// The web page of another address that may read the responses.
    fn allow_origin(&self) -> Option<&str> {
        None
    }
}

pub(crate) fn run<S: Service>(listener: &TcpListener, service: &Arc<S>) {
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
        let (service, slot) = (Arc::clone(service), Arc::clone(&open));
        let spawned = thread::Builder::new().spawn(move || {
            serve(stream, service.as_ref());
            drop(slot);
        });
        if let Err(e) = spawned {
            eprintln!("[hw-http-gateway] no thread for a connection: {e}");
        }
    }
}

fn serve(mut stream: TcpStream, service: &impl Service) {
    let (response, complete) = match read_request(&mut stream) {
        Ok(request) => (Some(service.answer(&request)), true),
        Err(refusal) => (refusal.response(), false),
    };
    let sent = response
        .map(|one| service.finish(one))
        .is_some_and(|one| one.send(&mut stream, service.allow_origin()).is_ok());
    if sent && !complete {
        discard_rest(&mut stream);
    }
}
