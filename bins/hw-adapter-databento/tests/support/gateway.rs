//! A gateway that speaks Databento's protocol on this computer: login, subscriptions, and
//! records in DBN.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use dbn::encode::dbn::MetadataEncoder;
use dbn::{Metadata, Record, SType};
use sha2::{Digest, Sha256};

use crate::program::{KEY, PATIENCE};

const CHALLENGE: &str = "made-up-challenge";

/// The fields of one line of the client.
pub(crate) type Request = BTreeMap<String, String>;

pub(crate) struct Gateway(TcpListener);

impl Gateway {
    pub(crate) fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self(listener)
    }

    pub(crate) fn address(&self) -> String {
        self.0.local_addr().unwrap().to_string()
    }

    /// The next connection, or `None` if none comes for so long.
    pub(crate) fn wait(&self, patience: Duration) -> Option<Session> {
        let start = Instant::now();
        while start.elapsed() < patience {
            if let Ok((stream, _)) = self.0.accept() {
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(PATIENCE)).unwrap();
                // CANCEL-SAFE: a read that takes too long fails the test.
                stream.set_nodelay(true).unwrap();
                let reader = BufReader::new(stream.try_clone().unwrap());
                return Some(Session { stream, reader });
            }
            thread::sleep(Duration::from_millis(5));
        }
        None
    }

    /// A client that has logged in.
    pub(crate) fn login(&self) -> Session {
        let mut session = self.wait(PATIENCE).expect("no connection");
        session.challenge();
        session.write(b"success=1|session_id=5\n");
        session
    }

    /// A client whose session has begun, with its requests.
    pub(crate) fn begin(&self) -> (Session, Vec<Request>) {
        let mut session = self.login();
        let requests = session.requests();
        session.start();
        (session, requests)
    }
}

pub(crate) struct Session {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Session {
    pub(crate) fn write(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    pub(crate) fn line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        assert!(line.ends_with('\n'), "{line:?}");
        line.trim_end().to_owned()
    }

    /// Check the answer to the challenge. Returns its other fields.
    pub(crate) fn challenge(&mut self) -> Request {
        self.write(b"lsg_version=0.0.0\n");
        self.write(format!("cram={CHALLENGE}\n").as_bytes());
        let answer = fields(&self.line());
        let hash = Sha256::digest(format!("{CHALLENGE}|{KEY}"));
        let hash: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(answer["auth"], format!("{hash}-{}", &KEY[KEY.len() - 5..]));
        assert_eq!(answer["encoding"], "dbn");
        answer
    }

    pub(crate) fn request(&mut self) -> Request {
        fields(&self.line())
    }

    /// The subscriptions before the client starts the session.
    pub(crate) fn requests(&mut self) -> Vec<Request> {
        let mut requests = Vec::new();
        loop {
            let line = self.line();
            if line == "start_session" {
                return requests;
            }
            requests.push(fields(&line));
        }
    }

    pub(crate) fn start(&mut self) {
        let metadata = metadata(None);
        let mut bytes = Vec::new();
        MetadataEncoder::new(&mut bytes).encode(&metadata).unwrap();
        self.write(&bytes);
    }

    pub(crate) fn send<R: Record + AsRef<[u8]>>(&mut self, record: &R) {
        self.write(record.as_ref());
    }

    /// Waits until the client has closed the connection.
    pub(crate) fn closed(&mut self) -> bool {
        let mut rest = Vec::new();
        self.reader.read_to_end(&mut rest).is_ok()
    }
}

pub(crate) fn metadata(schema: Option<dbn::Schema>) -> Metadata {
    Metadata::builder()
        .dataset("GLBX.MDP3")
        .schema(schema)
        .start(1)
        .stype_in(Some(SType::RawSymbol))
        .stype_out(SType::InstrumentId)
        .build()
}

fn fields(line: &str) -> Request {
    let pairs = line
        .split('|')
        .map(|pair| pair.split_once('=').expect(pair));
    pairs
        .map(|(name, value)| (name.into(), value.into()))
        .collect()
}
