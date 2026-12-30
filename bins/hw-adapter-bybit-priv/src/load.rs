//! The questions for one part of an account.

use std::collections::BTreeSet;
use std::time::Duration;

use hw_crypto_priv::{Holding as _, Row, State};
use serde_json::Value;
use tokio::time::{timeout_at, Instant};

use crate::access::Access;
use crate::api::{later, Api, ApiError, Call, FUNDING, UNIFIED};
use crate::holding::{Category, Holding, Part};
use crate::rows::{drop_empty_coins, funding, positions, unified, Listed};

/// So many holdings that a list lacks are asked for one by one. The others wait for a later load,
/// and are stale until then.
const MAX_PROOFS: usize = 20;

/// What to ask.
#[derive(Debug, Clone)]
pub(crate) struct Question {
    pub(crate) part: Part,
    pub(crate) access: Access,
    /// Everything of this part that is not closed.
    pub(crate) known: BTreeSet<Holding>,
    /// Whether an answer without some currencies is better than none.
    pub(crate) may_lack: bool,
    /// For all questions for single holdings together.
    pub(crate) proofs: Duration,
    pub(crate) turn: Turn,
}

/// Whose turn it is to be asked for alone. There can be more of them than one load asks for.
#[derive(Debug, Clone, Default)]
pub(crate) struct Turn {
    /// The exchange knew nothing of these the last time. The next look decides about them, so they
    /// come first.
    absent: BTreeSet<Holding>,
    /// The others go round, and this was the last one.
    last: Option<Holding>,
}

impl Turn {
    fn sort(&self, missing: Vec<Holding>) -> Vec<Holding> {
        let is_absent = |holding: &Holding| self.absent.contains(holding);
        let (mut sorted, others): (Vec<_>, Vec<_>) = missing.into_iter().partition(is_absent);
        let is_next = |holding: &Holding| Some(holding) > self.last.as_ref();
        let (next, rest): (Vec<_>, Vec<_>) = others.into_iter().partition(is_next);
        sorted.extend(next);
        sorted.extend(rest);
        sorted
    }
}

/// What a part has.
#[derive(Debug)]
pub(crate) struct Loaded {
    /// When the first answer was asked for.
    pub(crate) asked: Instant,
    /// The same in the time of the exchange, in milliseconds since 1970.
    pub(crate) asked_ms: u64,
    pub(crate) listed: Listed,
    /// Nobody can tell whether these are still there.
    pub(crate) doubtful: BTreeSet<Holding>,
    /// Why some currencies are missing.
    pub(crate) problem: Option<ApiError>,
    /// `None` if it is as before.
    pub(crate) turn: Option<Turn>,
}

impl Loaded {
    fn new(asked: Instant, asked_ms: u64, listed: Listed) -> Self {
        Self {
            asked,
            asked_ms,
            listed,
            doubtful: BTreeSet::new(),
            problem: None,
            turn: None,
        }
    }
}

pub(crate) async fn load(api: &Api, question: &Question) -> Result<Loaded, ApiError> {
    let is_isolated = question.access.modes.is_isolated();
    let may_lack = question.may_lack;
    let mut loaded = match question.part {
        Part::Linear => load_linear(api, may_lack).await?,
        Part::Inverse => load_positions(api, Category::Inverse, &[""], may_lack).await?,
        // Such an account cannot have any.
        Part::Options if is_isolated => {
            return Ok(Loaded::new(Instant::now(), 0, Listed::empty()));
        }
        Part::Options => load_positions(api, Category::Option, &[""], may_lack).await?,
        Part::Unified => load_coins(api, &question.access, &UNIFIED, UNIFIED_QUERY).await?,
        Part::Funding => load_coins(api, &question.access, &FUNDING, FUNDING_QUERY).await?,
    };
    if loaded.listed.is_whole {
        ask_for_missing(api, question, &mut loaded).await?;
    }
    Ok(loaded)
}

const UNIFIED_QUERY: &str = "accountType=UNIFIED";
const FUNDING_QUERY: &str = "accountType=FUND";

/// The coins of a wallet. If the key may not see them, nothing is known of them.
async fn load_coins(
    api: &Api,
    access: &Access,
    call: &Call,
    query: &str,
) -> Result<Loaded, ApiError> {
    let started = Instant::now();
    match coins(api, access, call, query, false).await {
        Err(problem @ ApiError::Refused { .. }) => {
            let mut listed = Listed::empty();
            listed.lack(format!("{problem}; what it would tell is stale"));
            Ok(Loaded::new(started, 0, listed))
        }
        loaded => loaded,
    }
}

async fn coins(
    api: &Api,
    access: &Access,
    call: &Call,
    query: &str,
    is_one: bool,
) -> Result<Loaded, ApiError> {
    let reply = api.ask(call, query).await?;
    let (mut result, asked_ms) = (reply.result, reply.asked_ms);
    if is_one {
        drop_empty_coins(&mut result);
    }
    let is_funding = call.path == FUNDING.path;
    let listed = api.lookup(|lookup| {
        if is_funding {
            funding(&result, &access.uid, asked_ms, lookup)
        } else {
            unified(&result, access.modes.is_isolated(), asked_ms, lookup)
        }
    });
    Ok(Loaded::new(reply.asked, asked_ms, listed))
}

/// Bybit lists linear positions for one currency at a time.
async fn load_linear(api: &Api, may_lack: bool) -> Result<Loaded, ApiError> {
    api.learn_contracts().await;
    let (currencies, are_all) = api.shared.contracts.currencies(api.region);
    let currencies: Vec<&str> = currencies.iter().map(String::as_str).collect();
    let mut loaded = load_positions(api, Category::Linear, &currencies, may_lack).await?;
    if !are_all {
        let note = "the list of contracts is missing; there can be positions in other currencies";
        loaded.listed.lack(note);
    }
    Ok(loaded)
}

/// `currencies` has one empty text if they do not matter. All rows together are one load, as old
/// as the first answer.
pub(crate) async fn load_positions(
    api: &Api,
    category: Category,
    currencies: &[&str],
    may_lack: bool,
) -> Result<Loaded, ApiError> {
    let mut loaded = Loaded::new(Instant::now(), 0, Listed::empty());
    let mut answers: usize = 0;
    for currency in currencies {
        let mut query = "limit=200".to_string();
        if !currency.is_empty() {
            query = format!("settleCoin={currency}&{query}");
        }
        let list = match api.list(category.name(), &query).await {
            Ok(list) => list,
            Err(problem) if is_of_one(&problem, may_lack) => {
                let name = category.name();
                let note = format!("{name} {currency}: {problem}; these are stale");
                loaded.listed.lack(note);
                if !matches!(problem, ApiError::Refused { .. }) {
                    loaded.problem = Some(problem);
                }
                continue;
            }
            Err(problem) => return Err(problem),
        };
        if answers == 0 {
            loaded.asked = list.asked;
        }
        answers = answers.saturating_add(1);
        for page in &list.pages {
            let mut page = api.lookup(|lookup| positions(category, currency, page, lookup));
            // Without a time nobody knows whether it is newer. It is as good as missing.
            page.rows
                .retain(|row| row.state != State::Closed || row.mark.is_some());
            loaded.listed.add(page);
        }
    }
    match loaded.problem {
        Some(problem) if answers == 0 => Err(problem),
        _ => Ok(loaded),
    }
}

/// Whether the other currencies can have an answer all the same.
fn is_of_one(problem: &ApiError, may_lack: bool) -> bool {
    match problem {
        ApiError::Refused { .. } => true,
        ApiError::Rest(_) | ApiError::Failed { .. } | ApiError::Unreadable { .. } => may_lack,
        ApiError::Clock(_)
        | ApiError::Key { .. }
        | ApiError::Time { .. }
        | ApiError::Blocked { .. } => false,
    }
}

/// A list can be old or wrong, so ask for each holding that it lacks. This never closes one, it
/// only prevents that: if the exchange still knows nothing of it, the lists decide.
async fn ask_for_missing(
    api: &Api,
    question: &Question,
    loaded: &mut Loaded,
) -> Result<(), ApiError> {
    let listed: BTreeSet<&Holding> = loaded.listed.rows.iter().map(|row| &row.holding).collect();
    let missing = question.known.iter().filter(|h| !listed.contains(*h));
    let missing = question.turn.sort(missing.cloned().collect());
    let deadline = later(Instant::now(), question.proofs);
    let mut turn = Turn {
        absent: BTreeSet::new(),
        last: question.turn.last.clone(),
    };
    let mut left = missing.into_iter();
    for holding in left.by_ref().take(MAX_PROOFS) {
        if !question.turn.absent.contains(&holding) {
            turn.last = Some(holding.clone());
        }
        match prove(api, &question.access, &holding, deadline).await? {
            Proof::Present(row) => loaded.listed.rows.push(row),
            Proof::Absent(note) => {
                loaded.listed.notes.extend(note);
                turn.absent.insert(holding);
            }
            Proof::Unknown { note, is_general } => {
                loaded.listed.notes.push(note);
                loaded.doubtful.insert(holding);
                if is_general {
                    break;
                }
            }
        }
    }
    loaded.doubtful.extend(left);
    loaded.turn = Some(turn);
    Ok(())
}

/// What a question for one holding has shown.
enum Proof {
    Present(Row<Holding>),
    /// The exchange knows nothing of it, or refuses to say so. Then there is something to log.
    Absent(Option<String>),
    /// If the trouble is general, the others would have it too.
    Unknown {
        note: String,
        is_general: bool,
    },
}

async fn prove(
    api: &Api,
    access: &Access,
    holding: &Holding,
    deadline: Instant,
) -> Result<Proof, ApiError> {
    let item = holding.item();
    // CANCEL-SAFE: a question changes nothing, and a later load asks again.
    let Ok(answer) = timeout_at(deadline, ask_for(api, access, holding)).await else {
        return Ok(Proof::Unknown {
            note: format!("{item} is not listed, and there was no time to ask for it; it is stale"),
            is_general: true,
        });
    };
    match answer {
        Ok(Some(row)) => Ok(Proof::Present(row)),
        Ok(None) => Ok(Proof::Absent(None)),
        // Such as for a contract that has expired.
        Err(problem @ ApiError::Refused { .. }) => Ok(Proof::Absent(Some(format!(
            "{item} is not listed, and {problem}; the lists alone decide"
        )))),
        Err(problem) if is_of_one(&problem, true) => Ok(Proof::Unknown {
            note: format!("{item} is not listed: {problem}; it is stale"),
            is_general: !matches!(problem, ApiError::Failed { status: 200, .. }),
        }),
        Err(problem) => Err(problem),
    }
}

/// `None` if the exchange says that nothing is left.
async fn ask_for(
    api: &Api,
    access: &Access,
    holding: &Holding,
) -> Result<Option<Row<Holding>>, ApiError> {
    let listed = match holding {
        Holding::Contract {
            category,
            symbol,
            settle,
            ..
        } if is_plain(symbol) => {
            let query = format!("symbol={symbol}&limit=200");
            let list = api.list(category.name(), &query).await?;
            let rows: Vec<Value> = list.pages.into_iter().flatten().collect();
            api.lookup(|lookup| positions(*category, settle, &rows, lookup))
        }
        Holding::Unified(coin) if is_plain(coin) => {
            let query = format!("{UNIFIED_QUERY}&coin={coin}");
            coins(api, access, &UNIFIED, &query, true).await?.listed
        }
        Holding::Funding(coin) if is_plain(coin) => {
            let query = format!("{FUNDING_QUERY}&coin={coin}");
            coins(api, access, &FUNDING, &query, true).await?.listed
        }
        // It has no question of its own.
        Holding::Contract { .. } | Holding::Unified(_) | Holding::Funding(_) | Holding::Total => {
            return Ok(None);
        }
    };
    if !listed.is_whole {
        return Err(ApiError::Unreadable {
            path: "the question for one holding",
            status: 200,
        });
    }
    let mut rows = listed.rows.into_iter();
    Ok(rows.find(|row| row.holding == *holding && row.state != State::Closed))
}

/// Whether a name of the exchange can be a part of a query as it is.
fn is_plain(name: &str) -> bool {
    name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
}
