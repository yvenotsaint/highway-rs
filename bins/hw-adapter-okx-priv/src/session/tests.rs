//! One session without its own task, so that time can be moved.

use hw_crypto_priv::test_support::Seen;
use hw_crypto_priv::{Row, State};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_POS_CURRENT};
use serde_json::{json, Value};
use tokio::time::advance;

use super::*;
use crate::tests::{World, FAST};

const SECOND: Duration = Duration::from_secs(1);

fn config(position_mode: &str) -> Value {
    json!({
        "uid": "700000000000000001", "acctLv": "2", "posMode": position_mode,
        "perm": "read_only", "ip": "192.0.2.10", "type": "0", "stgyType": "0", "roleType": "0",
        "spotRoleType": "0",
    })
}

fn contract() -> Holding {
    Holding::Contract {
        instrument: "BTC-USDT-SWAP".into(),
        currency: "USDT".into(),
        slot: hw_crypto_priv::Slot::Net,
        margin: hw_crypto_priv::Margin::Cross,
    }
}

fn listed(holding: Holding, is_whole: bool) -> Listed {
    let key = match holding {
        Holding::Contract { .. } => KEY_POS_CURRENT,
        _ => KEY_CASH_CURRENT,
    };
    let mut listed = Listed::new();
    listed.is_whole = is_whole;
    listed.rows.push(Row {
        holding,
        mark: Some(1),
        state: State::Open(vec![(key, Some(5))]),
    });
    listed
}

fn load(session: &mut Session, part: Part, is_whole: bool) {
    let holding = match part {
        Part::Positions => contract(),
        Part::Trading => Holding::Trading("USDT".into()),
        Part::Funding => Holding::Funding("ETH".into()),
    };
    let job = Job::Load(part);
    let schedule = session.schedules.get_mut(&job).unwrap();
    schedule.begin();
    schedule.succeeded(0);
    session.load(job, Instant::now(), listed(holding, is_whole));
}

async fn accepted(world: &World) -> Session {
    let shared = world.shared("mainnet", [true, true]);
    let mut session = crate::sessions(shared, &FAST).unwrap().remove(0);
    session.accept(&[config("net_mode")]).unwrap();
    session
}

/// Everything loaded, and the hub has it.
async fn loaded(world: &mut World) -> Session {
    let mut session = accepted(world).await;
    for _ in 0..2 {
        advance(SECOND).await;
        for part in PARTS {
            load(&mut session, part, true);
        }
    }
    session.service().unwrap();
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), Some(Seen::Live(5)));
    session
}

fn is_stale(world: &mut World, item: &str) -> bool {
    matches!(world.see(0, item), Some(Seen::Stale(_)))
}

fn wait_for(session: &Session, job: Job) -> Duration {
    let due = session.schedules[&job].due().unwrap();
    due.saturating_duration_since(Instant::now())
}

#[tokio::test(start_paused = true)]
async fn a_new_mode_throws_old_answers_away_and_starts_the_table_anew() {
    let mut world = World::new().await;
    let mut session = loaded(&mut world).await;
    session.jobs.spawn(std::future::pending());
    // As at the first check, so that no notice of a change gets into the log, which another
    // test searches.
    session.access = None;
    session.accept(&[config("long_short_mode")]).unwrap();
    assert!(session.jobs.is_empty());
    let Output::Account(table) = &session.output else {
        panic!("no account");
    };
    assert!(!table.is_loaded());
    session.service().unwrap();
    assert!(is_stale(&mut world, "POS_BTC-USDT-SWAP"));
}

#[tokio::test(start_paused = true)]
async fn every_part_goes_stale_without_loads() {
    let mut world = World::new().await;
    let mut session = loaded(&mut world).await;
    let pass = |session: &mut Session, seconds| {
        session.checked = Instant::now() + seconds;
        session.start_jobs();
        session.service().unwrap();
    };
    advance(31 * SECOND).await;
    pass(&mut session, Duration::ZERO);
    assert!(is_stale(&mut world, "POS_BTC-USDT-SWAP"));
    assert!(is_stale(&mut world, "CASH_UTA_USDT"));
    assert_eq!(world.see(0, "CASH_FUND_ETH"), Some(Seen::Live(5)));
    advance(90 * SECOND).await;
    pass(&mut session, Duration::ZERO);
    assert!(is_stale(&mut world, "CASH_FUND_ETH"));
}

#[tokio::test(start_paused = true)]
async fn a_key_that_cannot_be_checked_is_not_trusted_for_ever() {
    let mut world = World::new().await;
    let mut session = loaded(&mut world).await;
    advance(FAST.longest_trust + SECOND).await;
    session.start_jobs();
    session.service().unwrap();
    assert!(session.access.is_none());
    assert!(is_stale(&mut world, "CASH_FUND_ETH"));
}

#[tokio::test(start_paused = true)]
async fn a_refused_key_is_asked_again_after_ten_minutes() {
    let mut world = World::new().await;
    let mut session = loaded(&mut world).await;
    session.stop(Job::Check, &Stop::Refused(Refused::Rights));
    assert!(wait_for(&session, Job::Check) >= 600 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn only_what_is_missing_is_loaded_in_a_hurry() {
    let world = World::new().await;
    let mut session = accepted(&world).await;
    for _ in 0..2 {
        advance(SECOND).await;
        load(&mut session, Part::Positions, true);
        load(&mut session, Part::Trading, true);
    }
    // The funding account does not load, so the account is not loaded.
    load(&mut session, Part::Positions, true);
    load(&mut session, Part::Trading, true);
    for part in [Part::Positions, Part::Trading] {
        assert!(wait_for(&session, Job::Load(part)) >= FAST.trading);
    }
    let mut waits = Vec::new();
    for _ in 0..6 {
        advance(SECOND).await;
        load(&mut session, Part::Funding, false);
        waits.push(wait_for(&session, Job::Load(Part::Funding)));
    }
    assert!(waits.windows(2).all(|pair| pair[0] <= pair[1]), "{waits:?}");
    assert!(
        waits[0] <= FAST.gap && waits[5] >= FAST.funding,
        "{waits:?}"
    );
}
