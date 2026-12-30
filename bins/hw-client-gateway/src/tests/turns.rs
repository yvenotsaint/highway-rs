//! Whose turn it is when changes come faster than a client takes them.

use hw_types::stream_class::{CLASS_BOOK, CLASS_KV};

use super::*;
use crate::subs::{Request, Sent, Subscriptions};

const EVERY: Duration = Duration::from_millis(100);

/// A client that wants everything of the instruments from 1 to `count`.
fn everything(count: u32, now: Instant) -> Subscriptions {
    let mut subs = Subscriptions::default();
    let found: Vec<_> = (1..=count).map(|i| (i, format!("T.{i}").into())).collect();
    let request = Request::new(1, EVERY, u128::MAX, CLASS_KV | CLASS_BOOK, "T.*");
    subs.add(request, &found, now).unwrap();
    subs
}

#[test]
fn every_instrument_gets_its_turn_when_there_is_room_for_few() {
    let mut now = Instant::now();
    let mut subs = everything(100, now);
    let mut sent = [0_u32; 101];
    for _ in 0..200 {
        // All change all the time, and there is room for ten.
        subs.mark_all(1, false);
        let mut room = 10;
        subs.send_due(now, |inst, _, _| {
            if room == 0 {
                return Sent::NoRoom;
            }
            room -= 1;
            sent[inst as usize] += 1;
            Sent::All
        });
        now += EVERY;
    }
    let (least, most) = (sent[1..].iter().min(), sent[1..].iter().max());
    assert!(
        least >= Some(&19) && most <= Some(&21),
        "{least:?} {most:?}"
    );
}

#[test]
fn a_fast_interval_does_not_take_the_turns_of_a_slow_one() {
    let start = Instant::now();
    let mut subs = everything(50, start);
    let found: Vec<_> = (101..=150).map(|i| (i, format!("F.{i}").into())).collect();
    let fast = Request::new(2, Duration::from_millis(5), u128::MAX, CLASS_KV, "F.*");
    subs.add(fast, &found, start).unwrap();
    let mut sent = [0_u32; 151];
    for tick in 0..400 {
        subs.mark_all(1, false);
        let mut room = 5;
        subs.send_due(start + tick * Duration::from_millis(5), |inst, _, _| {
            if room == 0 {
                return Sent::NoRoom;
            }
            room -= 1;
            sent[inst as usize] += 1;
            Sent::All
        });
    }
    assert!(sent[1..=50].iter().all(|&count| count >= 10), "{sent:?}");
}

#[test]
fn a_book_that_waits_does_not_make_the_others_faster() {
    let start = Instant::now();
    let mut subs = everything(2, start);
    let mut sent = [Vec::new(), Vec::new()];
    for tick in 0..100_u32 {
        subs.mark_all(1, true);
        subs.send_due(
            start + tick * Duration::from_millis(5),
            |inst, _, changes| {
                if changes.keys != 0 {
                    sent[inst as usize - 1].push(tick);
                }
                // The book of the first is in the middle of an update.
                if inst == 1 {
                    Sent::NotBook
                } else {
                    Sent::All
                }
            },
        );
    }
    let expected = [0, 20, 40, 60, 80];
    assert_eq!(sent, [expected, expected]);
}

#[test]
fn a_book_that_waited_is_sent_once_it_is_whole() {
    let start = Instant::now();
    let mut subs = everything(1, start);
    subs.send_due(start, |_, _, _| Sent::NotBook);
    let mut books = 0;
    for tick in 1..10 {
        subs.send_due(start + tick * Duration::from_millis(5), |_, _, changes| {
            assert_eq!((changes.keys, changes.book), (0, true));
            books += 1;
            Sent::All
        });
    }
    assert_eq!(books, 1);
}

#[test]
fn a_new_instrument_gets_what_all_requests_that_match_it_ask_for() {
    let now = Instant::now();
    let mut subs = Subscriptions::default();
    let mut ask = |id, keys, classes, pattern| {
        let request = Request::new(id, EVERY, keys, classes, pattern);
        subs.add(request, &[], now).unwrap();
    };
    ask(1, 0b0001, CLASS_KV, "T.ONE");
    ask(2, 0b0010, CLASS_KV, "T.ONE");
    ask(3, 0b0100, CLASS_KV, "T.*");
    ask(4, 0b1000, CLASS_KV, "T.TWO");
    ask(5, 0, CLASS_BOOK, "OB5.T.ONE");
    let keys = |subs: &Subscriptions, path| subs.wanted_for(path).map(|w| (w.values(), w.depth));
    assert_eq!(keys(&subs, "T.ONE"), Some((0b0111, 5)));
    assert_eq!(keys(&subs, "T.THREE"), Some((0b0100, 0)));
    assert_eq!(keys(&subs, "S.ONE"), None);
    assert_eq!(subs.registered(7, &"T.ONE".into(), now), Ok(true));
    // Of two requests with the same path one ends, and the other one stays.
    assert_eq!(subs.remove(1), []);
    subs.remove(3);
    assert_eq!(keys(&subs, "T.ONE"), Some((0b0010, 5)));
    assert_eq!(keys(&subs, "T.THREE"), None);
    let sent = |subs: &mut Subscriptions| {
        let mut sent = Vec::new();
        subs.send_due(now, |inst, _, changes| {
            sent.push((inst, changes.keys, changes.book));
            Sent::All
        });
        sent
    };
    assert_eq!(sent(&mut subs), [(7, 0b0010, true)]);
}

#[test]
fn a_shorter_interval_ends_the_wait_of_what_changed_before() {
    let start = Instant::now();
    let mut subs = Subscriptions::default();
    let found = [(1, "T.ONE".into())];
    let slow = Request::new(1, Duration::from_secs(60), 1, CLASS_KV, "T.ONE");
    subs.add(slow, &found, start).unwrap();
    let count = |subs: &mut Subscriptions, now| {
        let mut count = 0;
        subs.send_due(now, |_, _, _| {
            count += 1;
            Sent::All
        });
        count
    };
    assert_eq!(count(&mut subs, start), 1);
    subs.mark(1, 1, false);
    let fast = Request::new(2, EVERY, 1, CLASS_KV, "T.ONE");
    subs.add(fast, &found, start).unwrap();
    assert_eq!(subs.queued(), 1);
    assert_eq!(count(&mut subs, start), 1);
    assert_eq!(subs.queued(), 0, "nothing is left of the long wait");
    // And it is not sent a second time when the long interval is over.
    assert_eq!(count(&mut subs, start + Duration::from_secs(61)), 0);
}
