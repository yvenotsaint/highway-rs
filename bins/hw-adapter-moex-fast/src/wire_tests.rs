//! Packets in the wire format of the templates, from the multicast payload to the store of
//! `hw-core`.

use hw_fast::{parse_templates_xml, FastDecoder, FastValue};
use hw_types::keys::{
    KEY_ACCRUEDINT, KEY_BID, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_HIGH, KEY_LAST, KEY_LASTTRADEDATE,
    KEY_LOTSIZE, KEY_MARKETPRICE, KEY_MINSTEP, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_PREVPRICE,
    KEY_STRIKE, KEY_TRADINGSTATUS, KEY_VALTODAY, KEY_VOLTODAY,
};
use hw_types::{flags, InstrumentClass, SourceId, SourceStatus};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::channels::Channels;
use crate::mapper::Mapper;
use crate::test_support::{
    asts_definition, feed, row, spectra_definition, trade, Adapter, Encoder, Row, Rows, Value,
    ASTS, D, DEFINITION, I, ORDER_LOG, ORDER_SNAPSHOT, OWN_ASTS, S, SPECTRA, TRADE_LIST, U,
};

// ---------------------------------------------------------------- ASTS

/// One `X-OLR-FOND` packet, put together by hand from the rules of FAST 1.1 and the small
/// template, so that a fault in the encoder of these tests cannot hide one in the decoder.
#[test]
fn a_packet_written_by_hand_decodes_to_the_last_byte() {
    let body: Vec<u8> = [
        &[0xC0][..],                                             // template id is present
        &[0x16, 0xE8],                                           // template 2920
        &[0x85],                                                 // MsgSeqNum 5
        &[0x03, 0x50, 0x03, 0x20, 0x6D, 0x60, 0x29, 0x52, 0xC0], // SendingTime
        &[0x82],                                                 // two entries
        // Everything but Yield is present.
        &[0x7F, 0xB8],
        &[0x81],                   // MDUpdateAction 0, optional
        &[0xB0],                   // MDEntryType "0"
        &[0x31, 0xB7],             // MDEntryID "17"
        &[0x53, 0x42, 0x45, 0xD2], // Symbol "SBER"
        &[0x8D],                   // RptSeq 12
        &[0xFE, 0x01, 0x58, 0xCD], // MDEntryPx 27725 * 10^-2
        &[0x82, 0x85],             // MDEntrySize 5 * 10^1
        &[0x09, 0x54, 0x52, 0xE8], // MDEntryDate 20261223
        &[0x30, 0x33, 0x09, 0xDC], // MDEntryTime 101500123
        &[0x07, 0x44, 0xC1],       // OrigTime 123456
        &[0xCF],                   // OrderStatus "O"
        &[0x54, 0x51, 0x42, 0xD2], // TradingSessionID "TQBR"
        &[0xCE],                   // TradingSessionSubID "N"
        // Only the type, the price and the size differ from the entry before.
        &[0xD8],
        &[0x83],             // MDUpdateAction 2
        &[0xB1],             // MDEntryType "1"
        &[0x31, 0xB8],       // MDEntryID "18"
        &[0x8E],             // RptSeq 13
        &[0xFF, 0x15, 0xD5], // MDEntryPx 2773 * 10^-1
        &[0x80],             // no MDEntrySize
    ]
    .concat();
    let mut decoder = FastDecoder::new(parse_templates_xml(OWN_ASTS).unwrap());
    let (msg, consumed) = decoder.decode_message(&body).unwrap();
    assert_eq!(consumed, body.len());
    assert_eq!(msg.template_name, "X-OLR-FOND");
    assert_eq!(msg.get_uint("SendingTime"), Some(261_223_101_500_123_456));

    let [bid, offer] = msg.get_sequence("GroupMDEntries").unwrap() else {
        panic!("not two entries");
    };
    assert_eq!(bid.get_uint("MDUpdateAction"), Some(0));
    assert_eq!(bid.get_str("MDEntryType"), Some("0"));
    assert_eq!(bid.get_str("MDEntryID"), Some("17"));
    assert_eq!(bid.get_int("RptSeq"), Some(12));
    assert_eq!(bid.get_decimal("MDEntryPx"), Some((27_725, -2)));
    assert_eq!(bid.get_decimal("MDEntrySize"), Some((5, 1)));
    assert_eq!(offer.get_uint("MDUpdateAction"), Some(2));
    assert_eq!(offer.get_str("MDEntryType"), Some("1"));
    assert_eq!(offer.get_str("MDEntryID"), Some("18"));
    assert_eq!(offer.get_int("RptSeq"), Some(13));
    assert_eq!(offer.get_decimal("MDEntryPx"), Some((2_773, -1)));
    assert_eq!(offer.get_decimal("MDEntrySize"), None);
    for entry in [bid, offer] {
        assert_eq!(entry.get_str("Symbol"), Some("SBER"));
        assert_eq!(entry.get_uint("MDEntryDate"), Some(20_261_223));
        assert_eq!(entry.get_uint("MDEntryTime"), Some(101_500_123));
        assert_eq!(entry.get_uint("OrigTime"), Some(123_456));
        assert_eq!(entry.get_decimal("Yield"), None);
        assert_eq!(entry.get_str("OrderStatus"), Some("O"));
        assert_eq!(entry.get_str("TradingSessionID"), Some("TQBR"));
        assert_eq!(entry.get_str("TradingSessionSubID"), Some("N"));
    }
}

fn without_size(mut entry: Row) -> Row {
    entry.0.retain(|(name, _)| *name != "MDEntrySize");
    entry
}

/// Five changes of two shares in one packet. The last two are new orders in VTBR. The entries
/// repeat most fields, which the packet leaves out.
fn burst() -> Row {
    let entries = vec![
        without_size(order(2, "0", "501", "VTBR", D(5_112, -2), D(0, 0))),
        without_size(order(2, "1", "502", "VTBR", D(51_455, -3), D(0, 0))),
        order(0, "1", "503", "LKOH", D(42_385, -1), D(14, 0)),
        order(0, "0", "504", "VTBR", D(51_125, -3), D(2, 4)),
        order(0, "1", "505", "VTBR", D(5_143, -2), D(2, 4)),
    ];
    row(&[("GroupMDEntries", Rows(entries))])
}

#[test]
fn order_log_packets_decode_to_the_last_byte() {
    let adapter = Adapter::asts("decode", AstsBookMode::Olr);
    let decode = |values: Row| {
        // Checks that no byte is left.
        let body = adapter.encode(5, 261_223_101_500_123_456, ORDER_LOG, &values.0);
        let (msg, _) = adapter.decoder_check(&body);
        assert_eq!(msg.template_name, "X-OLR-FOND");
        msg.get_sequence("GroupMDEntries").unwrap().to_vec()
    };
    let delete = without_size(order(2, "0", "101", "SBER", D(26_815, -2), D(0, 0)));
    let sber = &decode(row(&[("GroupMDEntries", Rows(vec![delete]))]))[0];
    assert_eq!(sber.get_str("Symbol"), Some("SBER"));
    assert_eq!(sber.get_str("MDEntryID"), Some("101"));
    assert_eq!(sber.get_uint("MDUpdateAction"), Some(2));
    assert_eq!(sber.get_decimal("MDEntryPx"), Some((26_815, -2)));
    assert_eq!(sber.get_decimal("MDEntrySize"), None);
    assert_eq!(sber.get_uint("MDEntryDate"), Some(20_261_223));

    let burst = decode(burst());
    let symbols: Vec<_> = burst.iter().map(|e| e.get_str("Symbol").unwrap()).collect();
    assert_eq!(symbols, ["VTBR", "VTBR", "LKOH", "VTBR", "VTBR"]);
    assert_eq!(burst[2].get_decimal("MDEntryPx"), Some((42_385, -1)));
    assert_eq!(burst[3].get_decimal("MDEntryPx"), Some((51_125, -3)));
    assert_eq!(burst[4].get_decimal("MDEntryPx"), Some((5_143, -2)));
    assert_eq!(burst[4].get_decimal("MDEntrySize"), Some((2, 4)));
    assert!(burst
        .iter()
        .all(|e| e.get_str("TradingSessionID") == Some("TQBR")));

    let mut deleted = without_size(order(2, "1", "602", "ASTR", D(21_655, -2), D(0, 0)));
    deleted.0.push(("OrigTime", U(654_321)));
    let astr = decode(row(&[(
        "GroupMDEntries",
        Rows(vec![
            order(0, "1", "601", "ASTR", D(21_615, -2), D(3, 2)),
            deleted,
            order(0, "1", "603", "ASTR", D(21_625, -2), D(3, 2)),
        ]),
    )]));
    assert_eq!(astr[0].get_decimal("MDEntryPx"), Some((21_615, -2)));
    assert_eq!(astr[0].get_decimal("MDEntrySize"), Some((3, 2)));
    assert_eq!(astr[1].get_decimal("MDEntrySize"), None);
    assert_eq!(astr[1].get_uint("OrigTime"), Some(654_321));
    assert_eq!(astr[2].get_decimal("MDEntrySize"), Some((3, 2)));
}

/// The order log has to work in both modes, because its templates say what it is.
#[test]
fn order_log_packets_make_a_book() {
    for (name, mode) in [
        ("book-olr", AstsBookMode::Olr),
        ("book-obr", AstsBookMode::Obr),
    ] {
        let mut adapter = Adapter::asts(name, mode);
        adapter.send(DEFINITION, &asts_definition("VTBR", D(5, -3), &["TQBR"]));
        adapter.send_on(0, 50_000, ORDER_LOG, &burst().0);
        assert_eq!(
            adapter.book("MOEX.TQBR.VTBR"),
            [vec![(51_125, 20_000, 1)], vec![(51_430, 20_000, 1)]]
        );
        assert!(
            !adapter.paths.contains_key("MOEX.TQBR.LKOH"),
            "LKOH has no definition yet"
        );
    }
}

/// One `X-OLR-FOND` item.
fn order(
    action: u64,
    side: &'static str,
    id: &'static str,
    symbol: &'static str,
    px: Value,
    qty: Value,
) -> Row {
    row(&[
        ("MDUpdateAction", U(action)),
        ("MDEntryType", S(side)),
        ("MDEntryID", S(id)),
        ("Symbol", S(symbol)),
        ("RptSeq", I(12)),
        ("MDEntryPx", px),
        ("MDEntrySize", qty),
        ("MDEntryDate", U(20_261_223)),
        ("OrderStatus", S("O")),
        ("TradingSessionID", S("TQBR")),
        ("TradingSessionSubID", S("N")),
    ])
}

const STATISTICS: u32 = 2823;
const TRADING_STATUS: u32 = 2106;

#[test]
fn asts_definition_covers_every_board() {
    let mut adapter = Adapter::asts("definition", AstsBookMode::Olr);
    adapter.send(
        DEFINITION,
        &asts_definition("SBER", D(1, -2), &["TQBR", "SMAL"]),
    );
    for path in ["MOEX.TQBR.SBER", "MOEX.SMAL.SBER"] {
        assert_eq!(adapter.paths[path].1, InstrumentClass::Equity);
        assert_eq!(adapter.value(path, KEY_DECIMALS), Some(2));
        assert_eq!(adapter.value(path, KEY_MINSTEP), Some(1));
        assert_eq!(adapter.value(path, KEY_LOTSIZE), Some(10));
        assert_eq!(adapter.value(path, KEY_TRADINGSTATUS), Some(17));
    }
    assert_eq!(adapter.paths.len(), 2);

    let status = |code| {
        [
            ("Symbol", S("SBER")),
            ("TradingSessionID", S("TQBR")),
            ("TradingSessionSubID", S("NA")),
            ("SecurityTradingStatus", I(code)),
        ]
    };
    adapter.send(2106, &status(2));
    assert_eq!(adapter.value("MOEX.TQBR.SBER", KEY_TRADINGSTATUS), Some(2));
    // The definitions repeat all day with the status from the start of their cycle.
    adapter.send(
        DEFINITION,
        &asts_definition("SBER", D(1, -2), &["TQBR", "SMAL"]),
    );
    assert_eq!(adapter.value("MOEX.TQBR.SBER", KEY_TRADINGSTATUS), Some(2));

    let mut bond = asts_definition("SU26238RMFS4", D(1, -3), &["TQOB"]);
    bond.retain(|(name, _)| *name != "CFICode");
    bond.push(("CFICode", S("DBFTFB")));
    adapter.send(DEFINITION, &bond);
    assert_eq!(
        adapter.paths["MOEX.TQOB.SU26238RMFS4"].1,
        InstrumentClass::Bond
    );
}

#[test]
fn asts_order_log_is_aggregated_by_price() {
    let mut adapter = Adapter::asts("order-log", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    adapter.send(
        ORDER_LOG,
        &[(
            "GroupMDEntries",
            Rows(vec![
                order(0, "0", "101", "SBER", D(27_725, -2), D(5, 1)),
                order(0, "0", "102", "SBER", D(27_725, -2), D(7, 0)),
                order(0, "1", "103", "SBER", D(2_773, -1), D(30, 0)),
                order(0, "1", "104", "SBER", D(278, 0), D(1, 0)),
            ]),
        )],
    );
    assert_eq!(
        adapter.book(path),
        [vec![(27_725, 57, 2)], vec![(27_730, 30, 1), (27_800, 1, 1)]]
    );
    // One order is reduced, two are deleted without a size.
    adapter.send(
        ORDER_LOG,
        &[(
            "GroupMDEntries",
            Rows(vec![
                order(1, "0", "101", "SBER", D(27_725, -2), D(20, 0)),
                without_size(order(2, "0", "102", "SBER", D(27_725, -2), D(0, 0))),
                without_size(order(2, "1", "103", "SBER", D(2_773, -1), D(0, 0))),
            ]),
        )],
    );
    assert_eq!(
        adapter.book(path),
        [vec![(27_725, 20, 1)], vec![(27_800, 1, 1)]]
    );

    // A snapshot in two messages: only the first one clears the book.
    for (first, id, px) in [(1, "201", 27_700), (0, "202", 27_690)] {
        let entry = row(&[
            ("MDEntryType", S("0")),
            ("MDEntryID", S(id)),
            ("MDEntryPx", D(px, -2)),
            ("MDEntrySize", D(3, 0)),
        ]);
        adapter.send(
            ORDER_SNAPSHOT,
            &[
                ("LastMsgSeqNumProcessed", U(9)),
                ("RptSeq", I(14)),
                ("LastFragment", U(1 - first)),
                ("RouteFirst", U(first)),
                ("TradingSessionID", S("TQBR")),
                ("Symbol", S("SBER")),
                ("GroupMDEntries", Rows(vec![entry])),
            ],
        );
    }
    assert_eq!(
        adapter.book(path),
        [vec![(27_700, 3, 1), (27_690, 3, 1)], vec![]]
    );
}

/// A fault in an earlier version: the old book was cleared in an update of its own, which had no
/// end. Clients saw no best price until the levels came.
#[test]
fn a_snapshot_is_one_update() {
    let mut adapter = Adapter::asts("one-update", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    let bid = order(0, "0", "101", "SBER", D(27_725, -2), D(5, 0));
    adapter.send(ORDER_LOG, &[("GroupMDEntries", Rows(vec![bid]))]);
    assert_eq!(adapter.value(path, KEY_BID), Some(27_725));

    let inst = adapter.paths[path].0;
    let ids = ["1", "2", "3", "4", "5"];
    adapter.channels = Channels::new(&[feed("TEST_A")]).unwrap();
    for (seq, count) in [(2_000, 5), (2_001, 0)] {
        let orders = (0i64..).zip(&ids[..count]).map(|(i, &id)| {
            row(&[
                ("MDEntryType", S("0")),
                ("MDEntryID", S(id)),
                ("MDEntryPx", D(27_700 - i, -2)),
                ("MDEntrySize", D(3, 0)),
            ])
        });
        let snapshot = [
            ("RptSeq", I(14)),
            ("TradingSessionID", S("TQBR")),
            ("Symbol", S("SBER")),
            ("GroupMDEntries", Rows(orders.collect())),
        ];
        let body = adapter.encode(seq, 261_223_101_500_123_456, ORDER_SNAPSHOT, &snapshot);
        adapter.arrive_unread(0, seq, &body);
        let mut ends = Vec::new();
        while let Some(slot) = adapter.ring.pop() {
            if slot.hdr.inst != inst {
                continue;
            }
            adapter.lvc.apply(&slot);
            ends.push(slot.hdr.flags & flags::LAST_IN_TXN != 0);
            let best = adapter.value(path, KEY_BID).unwrap();
            assert_eq!(best == 0, count == 0, "the best bid is {best}");
        }
        assert_eq!(ends.pop(), Some(true));
        assert!(!ends.contains(&true));
    }
    assert_eq!(adapter.book(path), [vec![], vec![]]);
}

/// The sum of the sizes at one price can be too large for a record, but later changes still
/// give the right one.
#[test]
fn sizes_that_do_not_fit_in_a_record_are_added_up() {
    let mut adapter = Adapter::asts("large", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    let mut send = |action, id, qty| {
        let entry = order(action, "0", id, "SBER", D(27_725, -2), D(qty, 0));
        adapter.send(ORDER_LOG, &[("GroupMDEntries", Rows(vec![entry]))]);
        adapter.book(path)[0].clone()
    };
    assert_eq!(send(0, "101", i64::MAX), [(27_725, i64::MAX, 1)]);
    assert_eq!(send(0, "102", i64::MAX), [(27_725, i64::MAX, 2)]);
    assert_eq!(send(0, "103", 5), [(27_725, i64::MAX, 3)]);
    assert_eq!(send(2, "101", 0), [(27_725, i64::MAX, 2)]);
    assert_eq!(send(2, "102", 0), [(27_725, 5, 1)]);
}

/// `hw-core` keeps 20 levels. When one of them goes, the 21st has to be sent.
#[test]
fn levels_move_up_from_below_the_depth_of_the_hub() {
    let mut adapter = Adapter::asts("deep", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    let ids: Vec<&'static str> = (0..50)
        .map(|i| &*Box::leak(format!("{i}").into_boxed_str()))
        .collect();
    let orders = |action, side, levels: std::ops::Range<i64>| {
        let sign = if side == "0" { -1 } else { 1 };
        let first = if side == "0" { 0 } else { 25 };
        let rows = levels.map(|i| {
            let px = D(27_000 + sign * (i + 1), -2);
            order(
                action,
                side,
                ids[(first + i) as usize],
                "SBER",
                px,
                D(i + 1, 0),
            )
        });
        [("GroupMDEntries", Rows(rows.collect()))]
    };
    let book = |levels: std::ops::Range<i64>| {
        [-1, 1].map(|sign| {
            levels
                .clone()
                .map(|i| (27_000 + sign * (i + 1), i + 1, 1))
                .collect::<Vec<_>>()
        })
    };
    for side in ["0", "1"] {
        adapter.send(ORDER_LOG, &orders(0, side, 0..25));
    }
    assert_eq!(adapter.book(path), book(0..20));
    for side in ["0", "1"] {
        adapter.send(ORDER_LOG, &orders(2, side, 0..3));
    }
    assert_eq!(adapter.book(path), book(3..23));
    for side in ["0", "1"] {
        adapter.send(ORDER_LOG, &orders(2, side, 3..24));
    }
    assert_eq!(adapter.book(path), book(24..25));
}

#[test]
fn asts_trades_come_from_the_trade_list_only() {
    let mut adapter = Adapter::asts("trades", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    let trades = Rows(vec![
        trade("9001", "B", D(27_725, -2)),
        trade("9002", "S", D(2_772, -1)),
    ]);
    adapter.send(TRADE_LIST, &[("GroupMDEntries", trades)]);
    let expected = [(27_725, 5, 9_001, 1, 2), (27_720, 5, 9_002, 2, 2)];
    assert_eq!(adapter.trades, expected);
    assert_eq!(adapter.value(path, KEY_LAST), Some(27_720));

    let value = |kind, name, value, flag: Option<&'static str>| {
        let mut fields = vec![
            ("MDUpdateAction", U(1)),
            ("MDEntryType", S(kind)),
            ("Symbol", S("SBER")),
            (name, value),
            ("TradingSessionID", S("TQBR")),
        ];
        fields.extend(flag.map(|f| ("OpenCloseSettlFlag", S(f))));
        Row(fields)
    };
    let mut volume = value("B", "MDEntrySize", D(12, 3), None);
    volume.0.push(("TradeValue", D(33_270, 2)));
    adapter.send(
        STATISTICS,
        &[(
            "GroupMDEntries",
            Rows(vec![
                value("2", "MDEntryPx", D(27_720, -2), None),
                value("7", "MDEntryPx", D(278, 0), None),
                value("m", "MDEntryPx", D(27_722, -2), None),
                value("y", "MDEntryPx", D(125, -1), None),
                value("5", "MDEntryPx", D(27_600, -2), Some("4")),
                value("m", "MDEntryPx", D(27_601, -2), Some("4")),
                volume,
            ]),
        )],
    );
    assert_eq!(
        adapter.trades, expected,
        "the last trade is not counted twice"
    );
    assert_eq!(adapter.value(path, KEY_HIGH), Some(27_800));
    assert_eq!(adapter.value(path, KEY_MARKETPRICE), Some(27_722));
    assert_eq!(adapter.value(path, KEY_ACCRUEDINT), Some(1_250));
    assert_eq!(adapter.value(path, KEY_PREVPRICE), Some(27_600));
    assert_eq!(adapter.value(path, KEY_CLOSEPRICE), None);
    assert_eq!(adapter.value(path, KEY_VOLTODAY), Some(12_000));
    assert_eq!(adapter.value(path, KEY_VALTODAY), Some(332_700_000));
}

/// A fault in an earlier version: such an instrument kept 2 decimals for good, which cuts 51.135 to
/// 51.13.
#[test]
fn market_data_before_the_definition_waits_for_the_price_precision() {
    let mut adapter = Adapter::asts("early", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    adapter.send(
        ORDER_LOG,
        &[(
            "GroupMDEntries",
            Rows(vec![
                order(0, "0", "1", "SBER", D(51_135, -3), D(9, 0)),
                order(0, "0", "2", "SBER", D(5_113, -2), D(4, 0)),
                order(0, "1", "3", "SBER", D(5_142, -2), D(6, 0)),
                order(1, "0", "1", "SBER", D(51_135, -3), D(8, 0)),
                order(2, "0", "2", "SBER", D(5_113, -2), D(4, 0)),
            ]),
        )],
    );
    let early = Rows(vec![trade("9001", "B", D(51_135, -3))]);
    adapter.send(TRADE_LIST, &[("GroupMDEntries", early)]);
    assert!(adapter.paths.is_empty() && adapter.trades.is_empty());

    adapter.send(DEFINITION, &asts_definition("SBER", D(5, -3), &["TQBR"]));
    assert_eq!(adapter.value(path, KEY_DECIMALS), Some(3));
    assert_eq!(
        adapter.book(path),
        [vec![(51_135, 8, 1)], vec![(51_420, 6, 1)]]
    );
    assert_eq!(adapter.trades, [(51_135, 5, 9_001, 1, 3)]);

    // What was held is not lost for the order log either: later changes refer to it.
    let delete = Rows(vec![order(2, "1", "3", "SBER", D(5_142, -2), D(6, 0))]);
    adapter.send(ORDER_LOG, &[("GroupMDEntries", delete)]);
    assert_eq!(adapter.book(path), [vec![(51_135, 8, 1)], vec![]]);

    // A repeated definition sends nothing again. This one is not newer, so it does not count.
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -4), &["TQBR"]));
    assert_eq!(adapter.trades.len(), 1);
    assert_eq!(adapter.value(path, KEY_DECIMALS), Some(3));
}

/// A fault in an earlier version: without a price step, 2 decimals were taken for good.
#[test]
fn a_definition_without_a_price_precision_does_not_publish() {
    let mut adapter = Adapter::asts("no-precision", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    let mut without = asts_definition("SBER", D(5, -3), &["TQBR"]);
    without.retain(|(name, _)| !["MinPriceIncrement", "GroupInstrAttrib"].contains(name));
    adapter.send(DEFINITION, &without);
    adapter.send(DEFINITION, &without);
    let bids = vec![
        order(0, "0", "1", "SBER", D(51_135, -3), D(9, 0)),
        order(0, "0", "2", "SBER", D(5_113, -2), D(4, 0)),
    ];
    adapter.send(ORDER_LOG, &[("GroupMDEntries", Rows(bids))]);
    assert!(adapter.paths.is_empty());

    adapter.send(DEFINITION, &asts_definition("SBER", D(5, -3), &["TQBR"]));
    let bids = [vec![(51_135, 9, 1), (51_130, 4, 1)], vec![]];
    assert_eq!(adapter.book(path), bids);

    // Once the precision is known, a definition without it changes nothing.
    adapter.send(DEFINITION, &without);
    assert_eq!(adapter.value(path, KEY_DECIMALS), Some(3));
    assert_eq!(adapter.book(path), bids);
}

/// `InstrAttribType` 27 is the price precision. It is used if there is no price step.
#[test]
fn the_price_precision_can_come_from_the_attributes() {
    let mut adapter = Adapter::asts("attribute", AstsBookMode::Olr);
    let mut definition = asts_definition("SBER", D(5, -3), &["TQBR"]);
    definition.retain(|(name, _)| !["MinPriceIncrement", "GroupInstrAttrib"].contains(name));
    let attribute =
        |kind, value| row(&[("InstrAttribType", I(kind)), ("InstrAttribValue", S(value))]);
    let attributes = Rows(vec![attribute(8, "182"), attribute(27, "4")]);
    definition.push(("GroupInstrAttrib", attributes));
    adapter.send(DEFINITION, &definition);
    assert_eq!(adapter.value("MOEX.TQBR.SBER", KEY_DECIMALS), Some(4));
}

/// A fault in an earlier version: the status was dropped, and the older one of the definition was
/// published.
#[test]
fn a_trading_status_before_the_definition_wins() {
    let mut adapter = Adapter::asts("status", AstsBookMode::Olr);
    let path = "MOEX.TQBR.SBER";
    for status in [18, 2] {
        adapter.send(
            TRADING_STATUS,
            &[
                ("Symbol", S("SBER")),
                ("TradingSessionID", S("TQBR")),
                ("SecurityTradingStatus", I(status)),
            ],
        );
    }
    assert!(adapter.paths.is_empty());
    adapter.send(
        DEFINITION,
        &asts_definition("SBER", D(1, -2), &["TQBR", "SMAL"]),
    );
    assert_eq!(adapter.value(path, KEY_TRADINGSTATUS), Some(2));
    assert_eq!(adapter.value("MOEX.SMAL.SBER", KEY_TRADINGSTATUS), Some(17));
}

/// The guide allows `J` in increments too, also for the whole market.
#[test]
fn an_empty_book_message_clears_asts_books() {
    let mut adapter = Adapter::asts("asts-empty", AstsBookMode::Olr);
    let (sber, vtbr) = ("MOEX.TQBR.SBER", "MOEX.TQBR.VTBR");
    let bid = |id, symbol| order(0, "0", id, symbol, D(5_113, -2), D(4, 0));
    let empty = |symbol| {
        let mut fields = vec![("MDEntryType", S("J")), ("RptSeq", I(13))];
        if let Some(symbol) = symbol {
            fields.extend([("Symbol", S(symbol)), ("TradingSessionID", S("TQBR"))]);
        }
        row(&fields)
    };
    let send = |adapter: &mut Adapter, entries| {
        adapter.send(ORDER_LOG, &[("GroupMDEntries", Rows(entries))]);
    };
    adapter.send(DEFINITION, &asts_definition("VTBR", D(1, -2), &["TQBR"]));
    // SBER is not defined yet. What came before its `J` is not held any more.
    send(
        &mut adapter,
        vec![bid("1", "SBER"), bid("2", "VTBR"), empty(Some("SBER"))],
    );
    adapter.send(DEFINITION, &asts_definition("SBER", D(1, -2), &["TQBR"]));
    send(&mut adapter, vec![bid("3", "SBER")]);
    let one = [vec![(5_113, 4, 1)], vec![]];
    assert_eq!(adapter.book(sber), one);
    assert_eq!(adapter.book(vtbr), one);

    // What follows `J` in the same message stays.
    let entries = vec![bid("4", "SBER"), empty(Some("SBER")), bid("5", "SBER")];
    send(&mut adapter, entries);
    assert_eq!(adapter.book(sber), one);
    assert_eq!(adapter.book(vtbr), one);

    send(&mut adapter, vec![empty(None)]);
    assert_eq!(adapter.book(sber), [vec![], vec![]]);
    assert_eq!(adapter.book(vtbr), [vec![], vec![]]);

    // The first orders of a book can be in the same message as `J`.
    adapter.send(DEFINITION, &asts_definition("GAZP", D(1, -2), &["TQBR"]));
    let later = order(0, "0", "7", "GAZP", D(5_100, -2), D(3, 0));
    send(
        &mut adapter,
        vec![bid("6", "GAZP"), empty(Some("GAZP")), later],
    );
    assert_eq!(
        adapter.book("MOEX.TQBR.GAZP"),
        [vec![(5_100, 3, 1)], vec![]]
    );
    // Order 6 is gone from the order log too.
    let delete = order(2, "0", "7", "GAZP", D(5_100, -2), D(3, 0));
    send(&mut adapter, vec![delete]);
    assert_eq!(adapter.book("MOEX.TQBR.GAZP"), [vec![], vec![]]);
}

// ---------------------------------------------------------------- SPECTRA

fn spectra_entry(kind: &'static str, id: u64, px: Value, qty: i64) -> Row {
    row(&[
        ("MDUpdateAction", U(0)),
        ("MDEntryType", S(kind)),
        ("SecurityID", U(id)),
        ("RptSeq", U(5)),
        ("MDEntryPx", px),
        ("MDEntrySize", I(qty)),
        ("MDEntryTime", U(101_500_123_456_789)),
    ])
}

#[test]
fn spectra_definitions_books_and_trades() {
    let mut adapter = Adapter::spectra("spectra");
    let (future, option) = ("MOEX.RFUD.SIH7", "MOEX.ROPT.SI93000BO7");
    adapter.send(47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    let mut put = spectra_definition(5_001, "Si93000BO7", "OPAFXS");
    put.push(("StrikePrice", D(93_000, 0)));
    adapter.send(47, &put);
    assert_eq!(adapter.paths[future].1, InstrumentClass::Future);
    assert_eq!(adapter.value(future, KEY_OPTIONTYPE), None);
    assert_eq!(adapter.value(future, KEY_LASTTRADEDATE), Some(20_270_318));
    assert_eq!(adapter.paths[option].1, InstrumentClass::Option);
    assert_eq!(adapter.value(option, KEY_OPTIONTYPE), Some(i64::from(b'P')));
    assert_eq!(adapter.value(option, KEY_STRIKE), Some(9_300_000));

    let mut bid = spectra_entry("0", 4_001, D(9_301, 1), 4);
    bid.0.push(("MDPriceLevel", U(1)));
    let mut deal = spectra_entry("2", 4_001, D(93_015, 0), 2);
    deal.0.extend([("MDEntryID", I(77)), ("OrderSide", S("2"))]);
    let entries = vec![
        bid,
        spectra_entry("1", 4_001, D(9_302_050, -2), 6),
        deal,
        spectra_entry("C", 5_001, D(0, 0), 420),
    ];
    adapter.send(31, &[("LastFragment", U(1)), ("MDEntries", Rows(entries))]);
    assert_eq!(
        adapter.book(future),
        [vec![(9_301_000, 4, 1)], vec![(9_302_050, 6, 1)]]
    );
    assert_eq!(adapter.trades, [(9_301_500, 2, 77, 2, 2)]);
    assert_eq!(adapter.value(option, KEY_OPENPOSITION), Some(420));

    // A snapshot replaces the book.
    let entry = row(&[
        ("MDEntryType", S("0")),
        ("MDEntryPx", D(93_000, 0)),
        ("MDEntryTime", U(101_500_123_456_789)),
        ("MDEntrySize", I(3)),
    ]);
    adapter.send(
        32,
        &[
            ("RptSeq", U(6)),
            ("TotNumReports", U(1)),
            ("LastMsgSeqNumProcessed", U(9)),
            ("SecurityID", U(4_001)),
            ("MDEntries", Rows(vec![entry])),
        ],
    );
    assert_eq!(adapter.book(future), [vec![(9_300_000, 3, 1)], vec![]]);
}

/// A fault in an earlier version: options had another source than the ring, so `hw-core` never
/// marked them as stale.
#[test]
fn options_go_stale_with_the_adapter() {
    let mut adapter = Adapter::spectra("stale");
    adapter.send(47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    adapter.send(47, &spectra_definition(5_001, "Si93000BC7", "OCAFXS"));
    let ring_source = SourceId::FastSpectraFut as u16;
    let mut stale = adapter
        .lvc
        .mark_source_status_raw(ring_source, 1_000, 1, SourceStatus::Stale);
    stale.sort_unstable();
    let mut all: Vec<_> = adapter.paths.values().map(|(inst, _)| *inst).collect();
    all.sort_unstable();
    assert_eq!(all.len(), 2);
    assert_eq!(stale, all);
}

/// A fault in an earlier version: `J` was ignored outside snapshots, so the old levels stayed.
#[test]
fn an_empty_book_message_clears_a_spectra_book() {
    let mut adapter = Adapter::spectra("spectra-empty");
    let path = "MOEX.RFUD.SIH7";
    adapter.send(47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    let empty = || {
        row(&[
            ("MDUpdateAction", U(0)),
            ("MDEntryType", S("J")),
            ("SecurityID", U(4_001)),
            ("RptSeq", U(6)),
            ("MDEntryTime", U(101_500_123_456_789)),
        ])
    };
    let bid = |price| spectra_entry("0", 4_001, D(price, 0), 4);
    let send = |adapter: &mut Adapter, entries| {
        adapter.send(31, &[("LastFragment", U(1)), ("MDEntries", Rows(entries))]);
    };
    send(&mut adapter, vec![bid(93_000)]);
    send(&mut adapter, vec![bid(93_010), empty(), bid(93_020)]);
    assert_eq!(adapter.book(path), [vec![(9_302_000, 4, 1)], vec![]]);
    send(&mut adapter, vec![empty()]);
    assert_eq!(adapter.book(path), [vec![], vec![]]);
}

/// `BookMessage` has single orders. Taken as price levels, the second would replace the first.
#[test]
fn spectra_order_log_is_decoded_but_not_taken_for_a_book() {
    let mut adapter = Adapter::spectra("orders");
    adapter.send(47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    let mut bid = spectra_entry("0", 4_001, D(93_010, 0), 4);
    bid.0.push(("MDPriceLevel", U(1)));
    adapter.send(31, &[("MDEntries", Rows(vec![bid]))]);
    let before = adapter.book("MOEX.RFUD.SIH7");

    let single = |id, qty| {
        row(&[
            ("MDEntryType", S("0")),
            ("MDEntryID", I(id)),
            ("MDEntryTime", U(101_500_123_456_789)),
            ("MDEntryPx", D(93_000, 0)),
            ("MDEntrySize", I(qty)),
            ("MDFlags", I(0x1001)),
        ])
    };
    adapter.send(
        30,
        &[
            ("LastMsgSeqNumProcessed", U(9)),
            ("RptSeq", U(6)),
            ("LastFragment", U(1)),
            ("RouteFirst", U(1)),
            ("ExchangeTradingSessionID", U(6_543)),
            ("SecurityID", U(4_001)),
            ("MDEntries", Rows(vec![single(-5, 3), single(6, 1)])),
        ],
    );
    assert_eq!(adapter.book("MOEX.RFUD.SIH7"), before);

    let template = parse_templates_xml(&SPECTRA).unwrap();
    let mut wire = row(&[
        ("MsgSeqNum", U(1)),
        ("SendingTime", U(2)),
        ("LastMsgSeqNumProcessed", U(9)),
        ("LastFragment", U(1)),
        ("RouteFirst", U(1)),
        ("ExchangeTradingSessionID", U(6_543)),
    ]);
    wire.0
        .push(("MDEntries", Rows(vec![single(-5, 3), single(6, 1)])));
    let (msg, _) = adapter.decoder_check(&Encoder::message(template.get(30).unwrap(), &wire));
    let entries = msg.get_sequence("MDEntries").unwrap();
    assert_eq!(entries[0].fields["MDEntryID"], FastValue::Int(-5));
    assert_eq!(entries[1].get_int("MDEntrySize"), Some(1));
    assert_eq!(entries[1].get_decimal("MDEntryPx"), Some((93_000, 0)));
}

/// Prices have at most 12 decimals, however small the price step is.
#[test]
fn the_smallest_spectra_price_step_has_twelve_decimals() {
    let mut adapter = Adapter::spectra("small-step");
    let mut definition = spectra_definition(4_001, "SiH7", "FXXXXX");
    definition.retain(|(name, _)| *name != "MinPriceIncrement");
    definition.push(("MinPriceIncrement", D(1, -128)));
    adapter.send(47, &definition);
    assert_eq!(adapter.value("MOEX.RFUD.SIH7", KEY_DECIMALS), Some(12));
}

// ---------------------------------------------------------------- channels

/// A fault in an earlier version: one packet counter for all channels dropped the lower-numbered
/// channel completely.
#[test]
fn every_channel_counts_its_own_packets() {
    let mut definitions = feed("X_IDF_A");
    definitions.replay = true;
    let feeds = [
        feed("X_OLR_A"),
        feed("X_OLR_B"),
        feed("X_TLR_A"),
        definitions,
    ];
    let mut adapter = Adapter::new("channels", &ASTS, &feeds, |ring| {
        Mapper::Asts(AstsFastMapper::new(
            SourceId::FastAstsFond,
            AstsBookMode::Olr,
            ring,
        ))
    });
    let orders = |id, px| {
        [(
            "GroupMDEntries",
            Rows(vec![order(0, "0", id, "SBER", D(px, -2), D(1, 0))]),
        )]
    };
    let trades = |id| [("GroupMDEntries", Rows(vec![trade(id, "B", D(27_725, -2))]))];

    // The adapter joins in the middle of a definition cycle. SBER comes in the next one.
    adapter.send_on(
        3,
        7_000,
        DEFINITION,
        &asts_definition("GAZP", D(1, -2), &["TQBR"]),
    );
    adapter.send_on(
        3,
        1,
        DEFINITION,
        &asts_definition("SBER", D(1, -2), &["TQBR"]),
    );
    adapter.send_on(
        3,
        2,
        DEFINITION,
        &asts_definition("LKOH", D(5, -1), &["TQBR"]),
    );
    assert_eq!(adapter.paths.len(), 3);

    adapter.send_on(0, 900_000, ORDER_LOG, &orders("1", 27_700));
    adapter.send_on(2, 5, TRADE_LIST, &trades("9001"));
    adapter.send_on(1, 900_000, ORDER_LOG, &orders("1", 27_700));
    adapter.send_on(2, 6, TRADE_LIST, &trades("9002"));
    // The B line is first this time.
    adapter.send_on(1, 900_001, ORDER_LOG, &orders("2", 27_710));
    adapter.send_on(0, 900_001, ORDER_LOG, &orders("2", 27_710));
    assert_eq!(adapter.trades.len(), 2);
    let bids = vec![(27_710, 1, 1), (27_700, 1, 1)];
    assert_eq!(adapter.book("MOEX.TQBR.SBER"), [bids, vec![]]);
    assert_eq!(adapter.gaps, 0);

    adapter.send_on(0, 900_003, ORDER_LOG, &orders("4", 27_720));
    assert_eq!(adapter.gaps, 1, "900002 is missing on both lines");
}

#[test]
fn the_channel_can_be_named_in_the_config() {
    let mut other = feed("BACKUP");
    other.channel = Some("X".into());
    let mut channels = Channels::new(&[feed("X_A"), other, feed("Y")]).unwrap();
    assert_eq!(channels.offer(0, 5), hw_fast::Offered::Process);
    assert_eq!(channels.offer(1, 5), hw_fast::Offered::Duplicate);
    assert_eq!(channels.offer(2, 5), hw_fast::Offered::Process);
}
