//! What the tests need to run the adapter from the multicast payload to the store of `hw-core`.
//! The packets are encoded here by the templates.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_fast::{
    parse_templates_xml, FastDecoder, FastFieldDef, FastFieldType, FastOperator, FastTemplate,
    TemplateRegistry,
};
use hw_lvc::Lvc;
use hw_ring::{ShmSpscConsumer, ShmSpscProducer};
use hw_types::{InstrumentClass, KeyId, RecordKind, SourceId, SourceStatus};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::channel::GAP_WAIT_NS;
use crate::channels::{Channels, FeedEndpoint};
use crate::mapper::Mapper;
use crate::spectra::SpectraFastMapper;

// ---------------------------------------------------------------- templates

/// The templates of MOEX are not in this repository. By default the tests take small ones with
/// the same names, types and order of fields. `scripts/get-moex-fast-templates.sh` gets the
/// official ones, and this variable names their directory. All tests then use them.
const OFFICIAL_TEMPLATES: &str = "HW_MOEX_FAST_TEMPLATES";

pub(crate) const OWN_ASTS: &str = include_str!("../fixtures/asts-test.xml");
pub(crate) const OWN_SPECTRA: &str = include_str!("../fixtures/spectra-test.xml");

pub(crate) static ASTS: LazyLock<String> =
    LazyLock::new(|| official("FIX50SP2-2025-Oct.xml").unwrap_or_else(|| OWN_ASTS.into()));
pub(crate) static SPECTRA: LazyLock<String> =
    LazyLock::new(|| official("spectra-templates.xml").unwrap_or_else(|| OWN_SPECTRA.into()));

/// `None` if the tests are to run without the official templates.
pub(crate) fn official(file: &str) -> Option<String> {
    let path = PathBuf::from(std::env::var_os(OFFICIAL_TEMPLATES)?).join(file);
    Some(read(&path))
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

// ---------------------------------------------------------------- encoder

/// Values to send, by field name. A field that is not here is sent as absent.
#[derive(Clone, Default)]
pub(crate) struct Row(pub Vec<(&'static str, Value)>);

#[derive(Clone, PartialEq)]
pub(crate) enum Value {
    U(u64),
    I(i64),
    D(i64, i8),
    S(&'static str),
    Rows(Vec<Row>),
}
pub(crate) use Value::{Rows, D, I, S, U};

impl PartialEq for Row {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

pub(crate) fn row(fields: &[(&'static str, Value)]) -> Row {
    Row(fields.to_vec())
}

/// Encodes by the FAST 1.1 rules. A copy field is left out whenever it repeats the last value, as
/// MOEX does.
#[derive(Default)]
pub(crate) struct Encoder {
    previous: HashMap<String, Option<Value>, RandomState>,
}

impl Encoder {
    pub(crate) fn message(template: &FastTemplate, values: &Row) -> Vec<u8> {
        let mut body = Vec::new();
        stop_bits(&mut body, i128::from(template.id), false);
        let mut pmap = vec![true];
        Self::default().fields(&template.fields, values, &mut pmap, &mut body);
        [pmap_bytes(&pmap), body].concat()
    }

    fn fields(
        &mut self,
        defs: &[FastFieldDef],
        values: &Row,
        pmap: &mut Vec<bool>,
        out: &mut Vec<u8>,
    ) {
        for (name, _) in &values.0 {
            assert!(
                defs.iter().any(|f| f.name == *name),
                "the template has no {name}"
            );
        }
        for f in defs {
            let value = values
                .0
                .iter()
                .find(|(name, _)| *name == f.name)
                .map(|(_, v)| v);
            assert!(
                f.exp_operator.is_none() && f.mant_operator.is_none(),
                "not in these templates"
            );
            if let FastFieldType::Sequence(children) = &f.field_type {
                self.sequence(f, children, value, out);
                continue;
            }
            match &f.operator {
                FastOperator::None => put(f, value, out),
                FastOperator::Constant(_) => assert!(!f.optional && value.is_none(), "{}", f.name),
                FastOperator::Default(_) | FastOperator::Increment(_) => {
                    pmap.push(value.is_some());
                    if value.is_some() {
                        put(f, value, out);
                    }
                }
                FastOperator::Copy(_) => {
                    let value = value.cloned();
                    let same = self.previous.get(&f.name).cloned().unwrap_or(None) == value;
                    pmap.push(!same);
                    if !same {
                        put(f, value.as_ref(), out);
                    }
                    self.previous.insert(f.name.clone(), value);
                }
                other => panic!("{}: {other:?} is not in these templates", f.name),
            }
        }
    }

    fn sequence(
        &mut self,
        f: &FastFieldDef,
        children: &[FastFieldDef],
        value: Option<&Value>,
        out: &mut Vec<u8>,
    ) {
        let (length, items) = children.split_first().unwrap();
        assert_eq!(length.operator, FastOperator::None);
        let Some(Rows(rows)) = value else {
            assert!(f.optional && value.is_none(), "{} is missing", f.name);
            out.push(0x80);
            return;
        };
        stop_bits(out, rows.len() as i128 + i128::from(f.optional), false);
        for values in rows {
            let mut pmap = Vec::new();
            let mut body = Vec::new();
            self.fields(items, values, &mut pmap, &mut body);
            // No presence map if no field needed a bit of it.
            if !pmap.is_empty() {
                out.extend(pmap_bytes(&pmap));
            }
            out.extend(body);
        }
    }
}

fn put(f: &FastFieldDef, value: Option<&Value>, out: &mut Vec<u8>) {
    let Some(value) = value else {
        assert!(f.optional, "{} is missing", f.name);
        out.push(0x80);
        return;
    };
    let nullable = |v: i128| v + i128::from(f.optional && v >= 0);
    match (&f.field_type, value) {
        (FastFieldType::UInt32 | FastFieldType::UInt64, U(v)) => {
            stop_bits(out, nullable(i128::from(*v)), false);
        }
        (FastFieldType::Int32 | FastFieldType::Int64, I(v)) => {
            stop_bits(out, nullable(i128::from(*v)), true);
        }
        (FastFieldType::Decimal, D(mantissa, exponent)) => {
            stop_bits(out, nullable(i128::from(*exponent)), true);
            stop_bits(out, i128::from(*mantissa), true);
        }
        (FastFieldType::AsciiString, S(text)) => {
            let (last, first) = text.as_bytes().split_last().unwrap();
            out.extend(first);
            out.push(last | 0x80);
        }
        (FastFieldType::Utf8String | FastFieldType::ByteVector, S(text)) => {
            stop_bits(out, nullable(text.len() as i128), false);
            out.extend(text.as_bytes());
        }
        (kind, _) => panic!("{} is {kind:?} in the template", f.name),
    }
}

fn stop_bits(out: &mut Vec<u8>, mut value: i128, signed: bool) {
    let mut bytes = Vec::new();
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        let sign_fits = !signed || (byte & 0x40 != 0) == (value < 0);
        bytes.push(byte);
        if (value == 0 || value == -1) && sign_fits {
            break;
        }
    }
    bytes[0] |= 0x80;
    out.extend(bytes.iter().rev());
}

fn pmap_bytes(bits: &[bool]) -> Vec<u8> {
    let mut bytes: Vec<u8> = bits
        .chunks(7)
        .map(|c| {
            c.iter()
                .enumerate()
                .map(|(i, &b)| u8::from(b) << (6 - i))
                .sum()
        })
        .collect();
    while bytes.len() > 1 && bytes.last() == Some(&0) {
        bytes.pop();
    }
    *bytes.last_mut().unwrap() |= 0x80;
    bytes
}

// ---------------------------------------------------------------- harness

/// The adapter from the multicast payload to the ring, and the store of `hw-core` behind it.
pub(crate) struct Adapter {
    pub(crate) decode: std::cell::RefCell<FastDecoder>,
    pub(crate) templates: std::rc::Rc<TemplateRegistry>,
    pub(crate) channels: Channels,
    pub(crate) decoder: FastDecoder,
    pub(crate) mapper: Mapper,
    pub(crate) ring: ShmSpscConsumer,
    /// The local clock.
    pub(crate) now_ns: u64,
    pub(crate) shm: std::path::PathBuf,
    pub(crate) hub_seq: u64,
    pub(crate) lvc: std::sync::Arc<Lvc>,
    pub(crate) paths: HashMap<String, (u32, InstrumentClass), RandomState>,
    /// Price, size, id, side and decimals.
    pub(crate) trades: Vec<(i64, i64, u64, u8, u8)>,
    pub(crate) gaps: usize,
    pub(crate) statuses: Vec<u8>,
}

pub(crate) fn feed(name: &str) -> FeedEndpoint {
    toml::from_str(&format!(
        "name = '{name}'\ngroup = '239.0.0.1'\nport = 1\niface = '127.0.0.1'"
    ))
    .unwrap()
}

impl Adapter {
    pub(crate) fn new(
        name: &str,
        xml: &str,
        feeds: &[FeedEndpoint],
        mapper: impl Fn(ShmSpscProducer) -> Mapper,
    ) -> Self {
        let shm =
            std::env::temp_dir().join(format!("hw-fast-wire-{name}-{}.ring", std::process::id()));
        let ring = ShmSpscConsumer::create(&shm, 1024, SourceId::FastAstsFond as u16).unwrap();
        let channels = Channels::new(feeds).unwrap();
        let mut mapper = mapper(ShmSpscProducer::open(&shm).unwrap());
        if channels.recovers_books() {
            mapper.enable_recovery();
        }
        Self {
            decode: FastDecoder::new(parse_templates_xml(xml).unwrap()).into(),
            templates: parse_templates_xml(xml).unwrap().into(),
            channels,
            now_ns: 1_000,
            decoder: FastDecoder::new(parse_templates_xml(xml).unwrap()),
            mapper,
            ring,
            shm,
            hub_seq: 0,
            lvc: Lvc::with_book_depth(64, 20),
            paths: HashMap::default(),
            trades: Vec::new(),
            gaps: 0,
            statuses: Vec::new(),
        }
    }

    pub(crate) fn asts(name: &str, mode: AstsBookMode) -> Self {
        Self::new(name, &ASTS, &[feed("TEST_A")], |ring| {
            Mapper::Asts(AstsFastMapper::new(SourceId::FastAstsFond, mode, ring))
        })
    }

    pub(crate) fn spectra(name: &str) -> Self {
        Self::new(name, &SPECTRA, &[feed("TEST_A")], |ring| {
            Mapper::Spectra(SpectraFastMapper::new(ring))
        })
    }

    /// Encode `values` with a production template and send them on `feed`.
    pub(crate) fn send_on(
        &mut self,
        feed: usize,
        seq: u32,
        template: u32,
        values: &[(&'static str, Value)],
    ) {
        let body = self.encode(seq, 20_261_223_101_500_123, template, values);
        self.receive(feed, seq, &body);
    }

    pub(crate) fn encode(
        &self,
        seq: u32,
        sending_time: u64,
        template: u32,
        values: &[(&'static str, Value)],
    ) -> Vec<u8> {
        let mut values = row(values);
        values.0.push(("MsgSeqNum", U(u64::from(seq))));
        values.0.push(("SendingTime", U(sending_time)));
        let body = Encoder::message(self.templates.get(template).unwrap(), &values);
        let (_, consumed) = self.decoder_check(&body);
        assert_eq!(consumed, body.len(), "every byte belongs to a field");
        body
    }

    pub(crate) fn decoder_check(&self, body: &[u8]) -> (hw_fast::DecodedFastMsg, usize) {
        let mut decoder = self.decode.borrow_mut();
        decoder.reset();
        decoder.decode_message(body).unwrap()
    }

    /// A packet, and then enough time for the other line.
    pub(crate) fn receive(&mut self, feed: usize, seq: u32, body: &[u8]) {
        self.arrive(feed, seq, body);
        self.wait_for_other_line();
    }

    pub(crate) fn wait_for_other_line(&mut self) {
        self.now_ns += GAP_WAIT_NS;
        self.channels
            .release(self.now_ns, &mut self.decoder, &mut self.mapper);
        self.read_ring();
    }

    pub(crate) fn arrive(&mut self, feed: usize, seq: u32, body: &[u8]) {
        let packet = [&seq.to_le_bytes(), body].concat();
        self.channels.receive(
            feed,
            &packet,
            self.now_ns,
            &mut self.decoder,
            &mut self.mapper,
        );
        self.read_ring();
    }

    pub(crate) fn read_ring(&mut self) {
        while let Some(mut slot) = self.ring.pop() {
            self.hub_seq += 1;
            slot.hdr.seq = self.hub_seq;
            if let Some(reg) = slot.as_path_reg() {
                let path = reg.path_str().unwrap().to_string();
                let class = InstrumentClass::from_u8(reg.class);
                assert!(self.paths.insert(path, (slot.hdr.inst, class)).is_none());
            } else if let Some(status) = slot.as_status() {
                self.statuses.push(status.status);
                self.gaps += usize::from(status.status == SourceStatus::ResyncBegin as u8);
                // As `hw-core` does. It matters for the status of one instrument.
                self.lvc.apply(&slot);
            } else {
                if slot.kind() == RecordKind::Trade {
                    let t = slot.as_trade().unwrap();
                    self.trades
                        .push((t.price, t.qty, t.trade_id, t.aggressor_side, t.decimals));
                }
                self.lvc.apply(&slot);
            }
        }
    }

    /// Take a packet, but leave its records in the ring.
    pub(crate) fn arrive_unread(&mut self, feed: usize, seq: u32, body: &[u8]) {
        let packet = [&seq.to_le_bytes(), body].concat();
        let (decoder, mapper) = (&mut self.decoder, &mut self.mapper);
        self.channels
            .receive(feed, &packet, self.now_ns, decoder, mapper);
    }

    pub(crate) fn release_unread(&mut self) {
        self.now_ns += GAP_WAIT_NS;
        let (decoder, mapper) = (&mut self.decoder, &mut self.mapper);
        self.channels.release(self.now_ns, decoder, mapper);
    }

    /// Empty the ring without a look at the records.
    pub(crate) fn drain(&mut self) {
        while self.ring.pop().is_some() {}
    }

    /// `seq` counts up by itself.
    pub(crate) fn send(&mut self, template: u32, values: &[(&'static str, Value)]) {
        let seq = self.hub_seq as u32 + 1_000;
        self.channels = Channels::new(&[feed("TEST_A")]).unwrap();
        self.send_on(0, seq, template, values);
    }

    pub(crate) fn value(&self, path: &str, key: KeyId) -> Option<i64> {
        self.lvc.read(self.paths[path].0)?.get_slot(key)
    }

    /// Price, size and number of orders of all bids and offers.
    pub(crate) fn book(&self, path: &str) -> [Vec<(i64, i64, u32)>; 2] {
        let book = self.lvc.read_book(self.paths[path].0).unwrap();
        [book.bid_slice(), book.ask_slice()].map(|side| {
            side.iter()
                .map(|l| (l.price, l.qty, l.num_orders))
                .collect()
        })
    }
}

impl Drop for Adapter {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.shm);
    }
}

// ---------------------------------------------------------------- messages

pub(crate) const DEFINITION: u32 = 2915;
pub(crate) const ORDER_LOG: u32 = 2920;
pub(crate) const ORDER_SNAPSHOT: u32 = 2910;
pub(crate) const TRADE_LIST: u32 = 2821;

/// `SecurityDefinition` with two boards, as in the instrument definition feed.
pub(crate) fn asts_definition(
    symbol: &'static str,
    step: Value,
    boards: &[&'static str],
) -> Vec<(&'static str, Value)> {
    let sessions = boards.iter().map(|&board| {
        row(&[
            ("TradingSessionID", S(board)),
            ("TradingSessionSubID", S("N")),
            ("SecurityTradingStatus", I(17)),
        ])
    });
    vec![
        ("TotNumReports", I(9_000)),
        ("Symbol", S(symbol)),
        ("SecurityID", S("RU0009029540")),
        ("CFICode", S("ESXXXX")),
        ("SecurityType", S("CS")),
        ("SecurityDesc", S("Сбербанк")),
        (
            "GroupInstrAttrib",
            Rows(vec![row(&[
                ("InstrAttribType", I(27)),
                ("InstrAttribValue", S("2")),
            ])]),
        ),
        ("Currency", S("RUB")),
        (
            "MarketSegmentGrp",
            Rows(vec![row(&[
                ("RoundLot", D(1, 1)),
                ("TradingSessionRulesGrp", Rows(sessions.collect())),
            ])]),
        ),
        ("MinPriceIncrement", step),
        ("FaceValue", D(3, 0)),
    ]
}

pub(crate) fn spectra_definition(
    id: u64,
    symbol: &'static str,
    cfi: &'static str,
) -> Vec<(&'static str, Value)> {
    let event = |kind, date| {
        row(&[
            ("EventType", I(kind)),
            ("EventDate", U(date)),
            ("EventTime", U(184_500_000_000_000)),
        ])
    };
    vec![
        ("TotNumReports", U(500)),
        ("Symbol", S(symbol)),
        ("SecurityDesc", S("Опцион Si")),
        ("SecurityID", U(id)),
        ("CFICode", S(cfi)),
        ("MarketSegmentID", S("D")),
        (
            "MDFeedTypes",
            Rows(vec![row(&[
                ("MDFeedType", S("FO-BOOK-20")),
                ("MarketDepth", U(20)),
            ])]),
        ),
        (
            "Underlyings",
            Rows(vec![row(&[("UnderlyingSymbol", S("SiH7"))])]),
        ),
        ("MinPriceIncrement", D(1, -2)),
        (
            "EvntGrp",
            Rows(vec![event(101, 20_270_319), event(7, 20_270_318)]),
        ),
    ]
}

pub(crate) fn trade(id: &'static str, side: &'static str, px: Value) -> Row {
    row(&[
        ("MDUpdateAction", U(0)),
        ("MDEntryType", S("z")),
        ("MDEntryID", S(id)),
        ("Symbol", S("SBER")),
        ("RptSeq", I(3)),
        ("OrderSide", S(side)),
        ("MDEntryPx", px),
        ("MDEntrySize", D(5, 0)),
        ("RefOrderID", S("101")),
        ("TradeValue", D(1_386_250, -2)),
        ("TradingSessionID", S("TQBR")),
    ])
}
