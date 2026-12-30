//! What a login asks Binance, away from what it publishes.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::access::{
    account_kind, modes, portfolio_modes, products, rights, AccountKind, Modes, Products, Refused,
};
use crate::api::{
    Api, ApiError, Endpoint, PoolName, CM_ACCOUNT, CM_CONTRACTS, CM_RISK, CROSS, EARN_FLEXIBLE,
    EARN_LOCKED, FUNDING, INFO, ISOLATED, OPT_ACCOUNT, OPT_POSITIONS, OVERVIEW, P2P, PERMISSIONS,
    PM_ACCOUNT, PM_BALANCE, PM_CM_ACCOUNT, PM_CM_RISK, PM_UM_ACCOUNT, PM_UM_CONFIG, PM_UM_RISK,
    PORTFOLIO, SPOT, UM_ACCOUNT, UM_CONFIG, UM_INFO, UM_POSITIONS, UM_SYMBOLS,
};
use crate::holding::Part;
use crate::rows::futures::{Coinm, Usdm};
use crate::rows::{earn, funding, margin, options, overview, pm, spot, Listed, Places};

/// COIN-M takes the modes that the load of USD-M has just asked for, if they are not older.
const SHARED_MODES_AGE: Duration = Duration::from_secs(60);
/// Settings of symbols change seldom.
const SYMBOLS_AGE: Duration = Duration::from_secs(300);

/// What is loaded together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Wallet {
    Spot,
    Usdm,
    Coinm,
    Cross,
    Isolated,
    Options,
    /// Coins and totals of portfolio margin.
    Pm,
    PmUm,
    PmCm,
    EarnFlexible,
    EarnLocked,
    Fund,
    P2p,
    /// Which wallets have money in them.
    Overview,
}

impl Wallet {
    pub(crate) const ALL: [Self; 14] = [
        Self::Spot,
        Self::Usdm,
        Self::Coinm,
        Self::Cross,
        Self::Isolated,
        Self::Options,
        Self::Pm,
        Self::PmUm,
        Self::PmCm,
        Self::EarnFlexible,
        Self::EarnLocked,
        Self::Fund,
        Self::P2p,
        Self::Overview,
    ];

    pub(crate) fn parts(self) -> &'static [Part] {
        match self {
            Self::Spot => &[Part::Spot],
            Self::Usdm => &[Part::UsdmCoins, Part::UsdmPositions, Part::UsdmLimits],
            Self::Coinm => &[Part::CoinmCoins, Part::CoinmPositions],
            Self::Cross => &[Part::Cross],
            Self::Isolated => &[Part::Isolated],
            Self::Options => &[Part::OptionCoins, Part::OptionPositions],
            Self::Pm => &[Part::PmCoins],
            Self::PmUm => &[Part::UsdmPositions, Part::UsdmLimits],
            Self::PmCm => &[Part::CoinmPositions],
            Self::EarnFlexible => &[Part::EarnFlexible],
            Self::EarnLocked => &[Part::EarnLocked],
            Self::Fund => &[Part::Fund],
            Self::P2p => &[Part::P2p],
            Self::Overview => &[Part::Unread],
        }
    }

    pub(crate) fn pool(self) -> PoolName {
        match self {
            Self::Spot => PoolName::Api,
            Self::Usdm | Self::Coinm => PoolName::Futures,
            Self::Cross
            | Self::Isolated
            | Self::EarnFlexible
            | Self::EarnLocked
            | Self::Fund
            | Self::P2p
            | Self::Overview => PoolName::Sapi,
            Self::Options => PoolName::Options,
            Self::Pm | Self::PmUm | Self::PmCm => PoolName::Portfolio,
        }
    }

    /// What the regular loads that share a limit cost together, for one login.
    pub(crate) fn weight(self) -> u32 {
        let calls: &[Endpoint] = match self {
            Self::Fund => return FUNDING.weight,
            Self::P2p => &[P2P],
            Self::Overview => &[OVERVIEW],
            Self::Spot => &[SPOT],
            Self::Usdm | Self::Coinm => &[UM_ACCOUNT, UM_CONFIG, UM_POSITIONS, CM_ACCOUNT, CM_RISK],
            Self::Cross | Self::Isolated => &[CROSS, ISOLATED],
            Self::Options => &[OPT_ACCOUNT, OPT_POSITIONS],
            Self::EarnFlexible | Self::EarnLocked => &[EARN_FLEXIBLE, EARN_LOCKED],
            Self::Pm | Self::PmUm | Self::PmCm => &[
                PM_ACCOUNT,
                PM_BALANCE,
                PM_UM_RISK,
                PM_UM_ACCOUNT,
                PM_UM_CONFIG,
                PM_CM_RISK,
                PM_CM_ACCOUNT,
            ],
        };
        calls
            .iter()
            .fold(0, |sum, call| sum.saturating_add(call.call.weight))
    }

    /// How many times the shortest interval this wallet is loaded at most.
    pub(crate) fn slowness(self) -> u32 {
        match self {
            Self::Spot | Self::Usdm | Self::Coinm | Self::Pm | Self::PmUm | Self::PmCm => 1,
            Self::Cross | Self::Isolated | Self::Options | Self::Fund => 2,
            // A page of Earn is heavy.
            Self::EarnFlexible | Self::EarnLocked | Self::P2p => 10,
            Self::Overview => 20,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Job {
    Check,
    Load(Wallet),
}

pub(crate) struct Done {
    pub(crate) job: Job,
    pub(crate) result: Result<Found, Problem>,
}

/// What the key check has found.
#[derive(Default)]
pub(crate) struct Checked {
    /// The account's own number. Not for the log.
    pub(crate) uid: String,
    pub(crate) wallets: BTreeSet<Wallet>,
    /// Wallets that the account has and that this program cannot read.
    pub(crate) unread: BTreeSet<Wallet>,
    pub(crate) notes: Vec<String>,
}

/// Without the number of the account.
impl fmt::Debug for Checked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Checked")
            .field("wallets", &self.wallets)
            .field("unread", &self.unread)
            .finish_non_exhaustive()
    }
}

pub(crate) enum Found {
    Checked(Box<Checked>),
    Loaded {
        asked: Instant,
        /// The number of the account, if the answer has it.
        uid: Option<String>,
        listed: Vec<Listed>,
        /// The modes of the futures with which the rows were read, asked after them.
        modes: Option<Modes>,
    },
    /// The names of the wallets that have something in them.
    Overview {
        asked: Instant,
        names: Vec<String>,
    },
    /// Binance does not have the call. No fault, and no money is known to be there.
    Absent,
    /// The wallet cannot be read.
    Left {
        reason: String,
    },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Problem {
    #[error(transparent)]
    Api(#[from] ApiError),
    #[error(transparent)]
    Refused(#[from] Refused),
}

pub(crate) async fn run_job(api: Arc<Api>, job: Job, contracts_age: Duration) -> Done {
    let result = match job {
        Job::Check => check(&api)
            .await
            .map(|checked| Found::Checked(Box::new(checked))),
        Job::Load(wallet) => load(&api, wallet, contracts_age).await,
    };
    Done { job, result }
}

const NOT_SHOWN: &str = "not shown: stock options, dual investment, on-chain yields, loans \
     and other debts, soft staking, PM Pro, Discount Buy, Portfolio Account investor, shares \
     on loan, unsettled money, copy trading and trading bots";

/// The rights of the key come first. Nothing else is asked with a key that may do more.
async fn check(api: &Api) -> Result<Checked, Problem> {
    let (products, kind) = if api.shared.checks_rights() {
        check_rights(api).await?
    } else {
        // Demo has no `/sapi`, so nothing tells what the account has: these are what exists.
        let products = Products {
            margin: false,
            futures: true,
            options: true,
            portfolio: false,
        };
        (products, AccountKind::Classic)
    };
    let spot = api.ask(&SPOT).await?.body;
    let mut checked = Checked {
        uid: uid_of(&spot).ok_or(Refused::Unreadable("uid"))?,
        ..Checked::default()
    };
    checked.wallets.insert(Wallet::Spot);
    // Demo has no `/sapi`.
    if api.shared.checks_rights() {
        checked.wallets.extend([
            Wallet::EarnFlexible,
            Wallet::EarnLocked,
            Wallet::Fund,
            Wallet::P2p,
            Wallet::Overview,
        ]);
        checked.notes.push(NOT_SHOWN.to_string());
    }
    match kind {
        AccountKind::Classic => classic_wallets(products, &mut checked),
        AccountKind::Portfolio => portfolio_wallets(products, &mut checked),
    }
    Ok(checked)
}

fn classic_wallets(products: Products, checked: &mut Checked) {
    if products.margin {
        checked.wallets.extend([Wallet::Cross, Wallet::Isolated]);
    }
    if products.options {
        checked.wallets.insert(Wallet::Options);
    }
    if products.futures {
        checked.wallets.extend([Wallet::Usdm, Wallet::Coinm]);
    }
}

/// Never the calls of the classic futures or margin: they are not the account's any more.
fn portfolio_wallets(products: Products, checked: &mut Checked) {
    checked
        .wallets
        .extend([Wallet::Pm, Wallet::PmUm, Wallet::PmCm]);
    if products.options {
        checked.unread.insert(Wallet::Options);
        let note = "the options of portfolio margin are not read";
        checked.notes.push(note.to_string());
    }
}

async fn check_rights(api: &Api) -> Result<(Products, AccountKind), Problem> {
    let needs_address = !api.shared.is_demo() && !api.shared.settings.allows_unbound_key;
    rights(&api.ask(&PERMISSIONS).await?.body, needs_address)?;
    let products = products(&api.ask(&INFO).await?.body)?;
    let portfolio = match api.ask(&PORTFOLIO).await {
        Ok(reply) => Some(reply.body),
        Err(ApiError::NotPortfolio { .. }) => None,
        Err(problem) => return Err(problem.into()),
    };
    let kind = account_kind(products, portfolio.as_ref())?;
    Ok((products, kind))
}

/// Whether the exchange has refused this one wallet. The key itself works elsewhere.
fn is_refused(problem: &ApiError) -> bool {
    matches!(problem, ApiError::Key { .. } | ApiError::NoProduct { .. })
}

fn uid_of(body: &Value) -> Option<String> {
    let uid = body.get("uid")?.as_u64()?;
    Some(uid.to_string())
}

async fn load(api: &Api, wallet: Wallet, contracts_age: Duration) -> Result<Found, Problem> {
    let found = match wallet {
        Wallet::Spot => return spot_load(api).await,
        Wallet::Usdm => usdm_load(api).await,
        Wallet::Coinm => coinm_load(api, contracts_age).await,
        Wallet::Cross => margin_load(api, &CROSS, margin::cross).await,
        Wallet::Isolated => margin_load(api, &ISOLATED, margin::isolated).await,
        Wallet::Options => options_load(api).await,
        Wallet::Pm => pm_load(api).await,
        Wallet::PmUm => pm_um_load(api, contracts_age).await,
        Wallet::PmCm => pm_cm_load(api, contracts_age).await,
        Wallet::EarnFlexible => earn_load(api, &EARN_FLEXIBLE, Part::EarnFlexible).await,
        Wallet::EarnLocked => earn_load(api, &EARN_LOCKED, Part::EarnLocked).await,
        Wallet::Fund => fund_load(api).await,
        Wallet::P2p => p2p_load(api).await,
        Wallet::Overview => overview_load(api).await,
    };
    match found {
        Err(Problem::Api(problem)) if is_refused(&problem) => Ok(Found::Left {
            reason: problem.to_string(),
        }),
        found => found,
    }
}

/// The modes of the futures. USD-M asks them with every load, after the rows: the client can
/// change them at any time, and they decide what the rows mean. COIN-M shares the answer.
async fn shared_modes(
    api: &Api,
    endpoint: &Endpoint,
    read: fn(&Value) -> Result<Modes, Refused>,
) -> Result<Modes, Problem> {
    Ok(read(&*api.ask_seldom(endpoint, SHARED_MODES_AGE).await?)?)
}

async fn new_modes(
    api: &Api,
    endpoint: &Endpoint,
    read: fn(&Value) -> Result<Modes, Refused>,
) -> Result<Modes, Problem> {
    Ok(read(&*api.ask_anew(endpoint).await?)?)
}

/// Without the spot wallet there is no number of the account, so a refusal stops the login.
async fn spot_load(api: &Api) -> Result<Found, Problem> {
    let reply = api.ask(&SPOT).await?;
    let uid = uid_of(&reply.body).ok_or(Refused::Unreadable("uid"))?;
    let asked_ms = api.exchange_ms(reply.asked)?;
    let places = |coin: &str| api.shared.settings.places(coin);
    let listed = spot::account(&reply.body, asked_ms, &places);
    Ok(Found::Loaded {
        asked: reply.asked,
        uid: Some(uid),
        listed: vec![listed],
        modes: None,
    })
}

async fn usdm_load(api: &Api) -> Result<Found, Problem> {
    let symbols = api.ask_seldom(&UM_SYMBOLS, SYMBOLS_AGE).await?;
    let account = api.ask(&UM_ACCOUNT).await?;
    let mode = new_modes(api, &UM_CONFIG, modes).await?;
    let positions = api.ask(&UM_POSITIONS).await?;
    let answers = Usdm {
        account: &account.body,
        positions: &positions.body,
        symbols: &symbols,
        modes: mode,
    };
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
        modes: Some(mode),
    })
}

async fn coinm_load(api: &Api, age: Duration) -> Result<Found, Problem> {
    let contracts = api.ask_public(&CM_CONTRACTS, age).await?;
    let account = api.ask(&CM_ACCOUNT).await?;
    let mode = shared_modes(api, &UM_CONFIG, modes).await?;
    let risk = api.ask(&CM_RISK).await?;
    let answers = Coinm {
        account: &account.body,
        risk: &risk.body,
        contracts: &contracts,
        modes: mode,
    };
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
        modes: Some(mode),
    })
}

async fn margin_load(
    api: &Api,
    endpoint: &Endpoint,
    read: fn(&Value, Places<'_>) -> Listed,
) -> Result<Found, Problem> {
    let reply = api.ask(endpoint).await?;
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked: reply.asked,
        uid: None,
        listed: vec![read(&reply.body, &places)],
        modes: None,
    })
}

async fn options_load(api: &Api) -> Result<Found, Problem> {
    let account = api.ask(&OPT_ACCOUNT).await?;
    let positions = api.ask(&OPT_POSITIONS).await?;
    let places = |coin: &str| api.shared.settings.places(coin);
    let now_ms = api.exchange_ms(positions.asked)?;
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: options::read(&account.body, &positions.body, now_ms, &places),
        modes: None,
    })
}

async fn pm_load(api: &Api) -> Result<Found, Problem> {
    let account = api.ask(&PM_ACCOUNT).await?;
    let balance = api.ask(&PM_BALANCE).await?;
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: vec![pm::coins(&account.body, &balance.body, &places)],
        modes: None,
    })
}

async fn pm_um_load(api: &Api, age: Duration) -> Result<Found, Problem> {
    let info = api.ask_public(&UM_INFO, age).await?;
    let risk = api.ask(&PM_UM_RISK).await?;
    let mode = new_modes(api, &PM_UM_CONFIG, portfolio_modes).await?;
    let margins = margins_of(api, &PM_UM_ACCOUNT).await?;
    let answers = pm::Um {
        risk: &risk.body,
        margins: margins.as_ref(),
        info: &info,
        modes: mode,
    };
    Ok(Found::Loaded {
        asked: risk.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
        modes: Some(mode),
    })
}

async fn pm_cm_load(api: &Api, age: Duration) -> Result<Found, Problem> {
    let contracts = api.ask_public(&CM_CONTRACTS, age).await?;
    let risk = api.ask(&PM_CM_RISK).await?;
    let mode = shared_modes(api, &PM_UM_CONFIG, portfolio_modes).await?;
    let margins = margins_of(api, &PM_CM_ACCOUNT).await?;
    let answers = pm::Cm {
        risk: &risk.body,
        margins: margins.as_ref(),
        contracts: &contracts,
        modes: mode,
    };
    Ok(Found::Loaded {
        asked: risk.asked,
        uid: None,
        listed: vec![answers.read(&|coin| api.shared.settings.places(coin))],
        modes: Some(mode),
    })
}

/// The margins of the positions. `None` if only they cannot be read: the positions still are,
/// but nothing counts as closed.
async fn margins_of(api: &Api, endpoint: &Endpoint) -> Result<Option<Value>, Problem> {
    match api.ask(endpoint).await {
        Ok(reply) => Ok(Some(reply.body)),
        Err(ApiError::Unreadable { .. } | ApiError::Failed { .. }) => Ok(None),
        Err(problem) => Err(problem.into()),
    }
}

async fn fund_load(api: &Api) -> Result<Found, Problem> {
    let reply = api.post_read(&FUNDING).await?;
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked: reply.asked,
        uid: None,
        listed: vec![funding::read(Part::Fund, &reply.body, &places)],
        modes: None,
    })
}

/// Binance adds this call on a date; until then there is no such path.
async fn p2p_load(api: &Api) -> Result<Found, Problem> {
    let reply = match api.ask(&P2P).await {
        Err(ApiError::Failed { status: 404, .. }) => return Ok(Found::Absent),
        reply => reply?,
    };
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked: reply.asked,
        uid: None,
        listed: vec![funding::read(Part::P2p, &reply.body, &places)],
        modes: None,
    })
}

async fn overview_load(api: &Api) -> Result<Found, Problem> {
    let reply = api.ask(&OVERVIEW).await?;
    let unreadable = ApiError::Unreadable {
        path: OVERVIEW.call.path,
        status: 200,
    };
    let names = overview::holding(&reply.body).ok_or(unreadable)?;
    Ok(Found::Overview {
        asked: reply.asked,
        names,
    })
}

/// All pages. The answer is whole only if they reach the total, which stayed the same.
async fn earn_load(api: &Api, endpoint: &Endpoint, part: Part) -> Result<Found, Problem> {
    let first = api.ask_page(endpoint, 1).await?;
    let asked = first.asked;
    let mut pages = earn::Pages::new(part);
    let mut more = pages.add(&first.body);
    for page in 2..=earn::MAX_PAGES {
        if !more {
            break;
        }
        more = pages.add(&api.ask_page(endpoint, page).await?.body);
    }
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked,
        uid: None,
        listed: vec![pages.read(&places)],
        modes: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_number_of_the_account_is_not_in_the_debug_text() {
        let checked = Checked {
            uid: "100200301".to_string(),
            ..Checked::default()
        };
        assert!(!format!("{checked:?}").contains("100200301"));
    }
}
