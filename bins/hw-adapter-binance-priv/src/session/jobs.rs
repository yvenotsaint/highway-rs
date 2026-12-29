//! What a login asks Binance, away from what it publishes.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::access::{
    account_kind, modes, portfolio_modes, products, rights, AccountKind, Modes, Products, Refused,
};
use crate::api::{
    Api, ApiError, Endpoint, PoolName, CM_ACCOUNT, CM_CONTRACTS, CM_RISK, CROSS, INFO, ISOLATED,
    OPT_ACCOUNT, OPT_POSITIONS, PERMISSIONS, PM_ACCOUNT, PM_BALANCE, PM_CM_ACCOUNT, PM_CM_RISK,
    PM_UM_ACCOUNT, PM_UM_CONFIG, PM_UM_RISK, PORTFOLIO, SPOT, UM_ACCOUNT, UM_CONFIG, UM_INFO,
    UM_POSITIONS, UM_SYMBOLS,
};
use crate::holding::Part;
use crate::rows::futures::{Coinm, Usdm};
use crate::rows::{margin, options, pm, spot, Listed, Places};

/// Settings of symbols change seldom.
const SYMBOLS_AGE: Duration = Duration::from_secs(300);
/// Contracts change seldom too.
const CONTRACTS_AGE: Duration = Duration::from_secs(3_600);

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
}

impl Wallet {
    pub(crate) const ALL: [Self; 9] = [
        Self::Spot,
        Self::Usdm,
        Self::Coinm,
        Self::Cross,
        Self::Isolated,
        Self::Options,
        Self::Pm,
        Self::PmUm,
        Self::PmCm,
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
        }
    }

    pub(crate) fn pool(self) -> PoolName {
        match self {
            Self::Spot => PoolName::Api,
            Self::Usdm | Self::Coinm => PoolName::Futures,
            Self::Cross | Self::Isolated => PoolName::Sapi,
            Self::Options => PoolName::Options,
            Self::Pm | Self::PmUm | Self::PmCm => PoolName::Portfolio,
        }
    }

    /// What the regular loads that share a limit cost together, for one login.
    pub(crate) fn weight(self) -> u32 {
        let calls: &[Endpoint] = match self {
            Self::Spot => &[SPOT],
            Self::Usdm | Self::Coinm => &[UM_ACCOUNT, UM_POSITIONS, CM_ACCOUNT, CM_RISK],
            Self::Cross | Self::Isolated => &[CROSS, ISOLATED],
            Self::Options => &[OPT_ACCOUNT, OPT_POSITIONS],
            Self::Pm | Self::PmUm | Self::PmCm => &[
                PM_ACCOUNT,
                PM_BALANCE,
                PM_UM_RISK,
                PM_UM_ACCOUNT,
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
            Self::Cross | Self::Isolated | Self::Options => 2,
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
#[derive(Debug, Default)]
pub(crate) struct Checked {
    /// The account's own number. Not for the log.
    pub(crate) uid: String,
    pub(crate) wallets: BTreeSet<Wallet>,
    /// `None` if the futures cannot be read.
    pub(crate) modes: Option<Modes>,
    pub(crate) notes: Vec<String>,
}

pub(crate) enum Found {
    Checked(Box<Checked>),
    Loaded {
        asked: Instant,
        /// The number of the account, if the answer has it.
        uid: Option<String>,
        listed: Vec<Listed>,
    },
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

pub(crate) async fn run_job(api: Arc<Api>, job: Job, modes: Option<Modes>) -> Done {
    let result = match job {
        Job::Check => check(&api)
            .await
            .map(|checked| Found::Checked(Box::new(checked))),
        Job::Load(wallet) => load(&api, wallet, modes).await,
    };
    Done { job, result }
}

/// The rights of the key come first. Nothing else is asked with a key that may do more.
async fn check(api: &Api) -> Result<Checked, Problem> {
    let (products, kind) = if api.shared.checks_rights() {
        check_rights(api).await?
    } else {
        // Binance has no other calls for demo accounts than those of these wallets.
        let products = Products {
            margin: false,
            futures: true,
            options: false,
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
    match kind {
        AccountKind::Classic => classic_wallets(api, products, &mut checked).await?,
        AccountKind::Portfolio => portfolio_wallets(api, products, &mut checked).await?,
    }
    Ok(checked)
}

async fn classic_wallets(
    api: &Api,
    products: Products,
    checked: &mut Checked,
) -> Result<(), Problem> {
    if products.margin {
        checked.wallets.extend([Wallet::Cross, Wallet::Isolated]);
    }
    if products.options {
        checked.wallets.insert(Wallet::Options);
    }
    if products.futures {
        checked.wallets.extend([Wallet::Usdm, Wallet::Coinm]);
        checked.modes = read_modes(api, &UM_CONFIG, modes, &mut checked.notes).await?;
    }
    Ok(())
}

/// Never the calls of the classic futures or margin: they are not the account's any more.
async fn portfolio_wallets(
    api: &Api,
    products: Products,
    checked: &mut Checked,
) -> Result<(), Problem> {
    checked
        .wallets
        .extend([Wallet::Pm, Wallet::PmUm, Wallet::PmCm]);
    checked.modes = read_modes(api, &PM_UM_CONFIG, portfolio_modes, &mut checked.notes).await?;
    if products.options {
        let note = "the options of portfolio margin are not read";
        checked.notes.push(note.to_string());
    }
    Ok(())
}

/// `None` if Binance refuses the key for this product.
async fn read_modes(
    api: &Api,
    endpoint: &Endpoint,
    read: fn(&Value) -> Result<Modes, Refused>,
    notes: &mut Vec<String>,
) -> Result<Option<Modes>, Problem> {
    match api.ask(endpoint).await {
        Ok(reply) => Ok(Some(read(&reply.body)?)),
        Err(problem) if is_refused(&problem) => {
            notes.push(format!("the futures are left out: {problem}"));
            Ok(None)
        }
        Err(problem) => Err(problem.into()),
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

async fn load(api: &Api, wallet: Wallet, modes: Option<Modes>) -> Result<Found, Problem> {
    let found = match wallet {
        Wallet::Spot => return spot_load(api).await,
        Wallet::Usdm => match modes {
            Some(modes) => usdm_load(api, modes).await,
            None => return Ok(unknown_modes()),
        },
        Wallet::Coinm => match modes {
            Some(modes) => coinm_load(api, modes).await,
            None => return Ok(unknown_modes()),
        },
        Wallet::Cross => margin_load(api, &CROSS, margin::cross).await,
        Wallet::Isolated => margin_load(api, &ISOLATED, margin::isolated).await,
        Wallet::Options => options_load(api).await,
        Wallet::Pm => pm_load(api).await,
        Wallet::PmUm => match modes {
            Some(modes) => pm_um_load(api, modes).await,
            None => return Ok(unknown_modes()),
        },
        Wallet::PmCm => match modes {
            Some(modes) => pm_cm_load(api, modes).await,
            None => return Ok(unknown_modes()),
        },
    };
    match found {
        Err(Problem::Api(problem)) if is_refused(&problem) => Ok(Found::Left {
            reason: problem.to_string(),
        }),
        found => found,
    }
}

fn unknown_modes() -> Found {
    Found::Left {
        reason: "the position mode is not known".to_string(),
    }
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
    })
}

async fn usdm_load(api: &Api, modes: Modes) -> Result<Found, Problem> {
    let symbols = api.ask_seldom(&UM_SYMBOLS, SYMBOLS_AGE).await?;
    let account = api.ask(&UM_ACCOUNT).await?;
    let positions = api.ask(&UM_POSITIONS).await?;
    let answers = Usdm {
        account: &account.body,
        positions: &positions.body,
        symbols: &symbols,
        modes,
    };
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
    })
}

async fn coinm_load(api: &Api, modes: Modes) -> Result<Found, Problem> {
    let contracts = api.ask_public(&CM_CONTRACTS, CONTRACTS_AGE).await?;
    let account = api.ask(&CM_ACCOUNT).await?;
    let risk = api.ask(&CM_RISK).await?;
    let answers = Coinm {
        account: &account.body,
        risk: &risk.body,
        contracts: &contracts,
        modes,
    };
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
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
    })
}

async fn options_load(api: &Api) -> Result<Found, Problem> {
    let account = api.ask(&OPT_ACCOUNT).await?;
    let positions = api.ask(&OPT_POSITIONS).await?;
    let places = |coin: &str| api.shared.settings.places(coin);
    Ok(Found::Loaded {
        asked: account.asked,
        uid: None,
        listed: options::read(&account.body, &positions.body, &places),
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
    })
}

async fn pm_um_load(api: &Api, modes: Modes) -> Result<Found, Problem> {
    let info = api.ask_public(&UM_INFO, CONTRACTS_AGE).await?;
    let risk = api.ask(&PM_UM_RISK).await?;
    let margins = margins_of(api, &PM_UM_ACCOUNT).await?;
    let answers = pm::Um {
        risk: &risk.body,
        margins: margins.as_ref(),
        info: &info,
        modes,
    };
    Ok(Found::Loaded {
        asked: risk.asked,
        uid: None,
        listed: answers.read(&|coin| api.shared.settings.places(coin)),
    })
}

async fn pm_cm_load(api: &Api, modes: Modes) -> Result<Found, Problem> {
    let contracts = api.ask_public(&CM_CONTRACTS, CONTRACTS_AGE).await?;
    let risk = api.ask(&PM_CM_RISK).await?;
    let margins = margins_of(api, &PM_CM_ACCOUNT).await?;
    let answers = pm::Cm {
        risk: &risk.body,
        margins: margins.as_ref(),
        contracts: &contracts,
        modes,
    };
    Ok(Found::Loaded {
        asked: risk.asked,
        uid: None,
        listed: vec![answers.read(&|coin| api.shared.settings.places(coin))],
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
