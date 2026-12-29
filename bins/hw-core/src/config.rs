//! The TOML configuration file.

use std::net::SocketAddr;
use std::path::PathBuf;

use hw_gateway::RbacConfig;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CoreConfig {
    pub(crate) node: NodeConfig,
    pub(crate) runtime: RuntimeConfig,
    pub(crate) gateway: GatewaySection,
    #[serde(default)]
    pub(crate) adapters: Vec<AdapterRingConfig>,
    #[serde(default)]
    pub(crate) rbac: RbacConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct NodeConfig {
    pub(crate) name: String,
    #[serde(default = "default_instrument_capacity")]
    pub(crate) instrument_capacity: usize,
    #[serde(default = "default_broadcast_capacity")]
    pub(crate) broadcast_capacity: usize,
    /// Order book depth per instrument (1..=50, default 20; configurable on restart).
    #[serde(default = "default_book_depth")]
    pub(crate) book_depth: usize,
    /// Maximum concurrent instruments with active L2 order books (default 16384).
    #[serde(default = "default_max_books")]
    pub(crate) max_books: usize,
    pub(crate) snapshot_dir: PathBuf,
    #[serde(default = "default_snapshot_interval_s")]
    pub(crate) snapshot_interval_s: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RuntimeConfig {
    #[serde(default = "default_profile")]
    pub(crate) profile: String,
    #[serde(default = "default_idle_strategy")]
    pub(crate) idle_strategy: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GatewaySection {
    pub(crate) tcp: SocketAddr,
    #[serde(default = "default_max_sessions")]
    pub(crate) max_sessions: usize,
    #[serde(default = "default_heartbeat_ms")]
    pub(crate) heartbeat_ms: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AdapterRingConfig {
    pub(crate) name: String,
    pub(crate) source_id: u16,
    pub(crate) shm_path: PathBuf,
    #[serde(default = "default_spsc_capacity")]
    pub(crate) capacity: usize,
}

fn default_instrument_capacity() -> usize {
    262_144
}

fn default_broadcast_capacity() -> usize {
    65_536
}

fn default_book_depth() -> usize {
    hw_lvc::DEFAULT_BOOK_DEPTH
}

fn default_max_books() -> usize {
    16_384
}

fn default_snapshot_interval_s() -> u64 {
    60
}

fn default_profile() -> String {
    "vm".into()
}

fn default_idle_strategy() -> String {
    "spin_then_yield".into()
}

fn default_max_sessions() -> usize {
    1200
}

fn default_heartbeat_ms() -> u32 {
    1000
}

fn default_spsc_capacity() -> usize {
    65_536
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_access::{AccessError, AccessPolicy, TokenHash};
    use hw_gateway::rbac::sha256_hex;
    use hw_gateway::{RbacConfigError, RbacPolicy};

    #[test]
    fn the_example_files_are_valid() {
        for text in [
            include_str!("../../../deploy/highway.example.toml"),
            include_str!("../../../deploy/highway.baremetal.toml"),
        ] {
            let cfg: CoreConfig = toml::from_str(text).unwrap();
            assert!(!cfg.adapters.is_empty());
        }
    }

    /// An unchanged copy must not give the example's private data to anybody.
    #[test]
    fn the_baremetal_example_needs_a_token_of_your_own() {
        let text = include_str!("../../../deploy/highway.baremetal.toml");
        let check = |text: &str| {
            let cfg: CoreConfig = toml::from_str(text).unwrap();
            RbacPolicy::from_config(&cfg.rbac)
        };
        assert!(matches!(
            check(text),
            Err(RbacConfigError::InvalidHash { .. })
        ));
        let hash = sha256_hex(b"example");
        let filled_in = text.replace("REPLACE_WITH_THE_SHA256_OF_YOUR_SECRET", &hash);
        assert!(check(&filled_in).is_ok());
    }

    /// An unchanged copy must not let anybody in.
    #[test]
    fn the_access_example_needs_tokens_of_your_own() {
        let text = include_str!("../../../deploy/access.example.toml");
        assert!(matches!(
            AccessPolicy::from_text(text),
            Err(AccessError::MalformedHash { .. })
        ));
        let filled_in = ["THE_ADMIN_TOKEN", "ALICES_TOKEN", "THE_GATEWAY_TOKEN"]
            .iter()
            .fold(text.to_owned(), |text, owner| {
                let placeholder = format!("REPLACE_WITH_THE_SHA256_OF_{owner}");
                text.replace(&placeholder, &sha256_hex(owner.as_bytes()))
            });
        let policy = AccessPolicy::from_text(&filled_in).unwrap();
        let gateway = policy.login(&TokenHash::of("THE_GATEWAY_TOKEN")).unwrap();
        assert!(gateway.view.shows_all_market_data());
    }

    #[test]
    fn only_a_few_settings_are_required() {
        let text =
            "runtime = {}\n[node]\nname = 'n'\nsnapshot_dir = 'd'\n[gateway]\ntcp = '127.0.0.1:1'";
        let cfg: CoreConfig = toml::from_str(text).unwrap();
        assert_eq!(cfg.node.instrument_capacity, 262_144);
        assert_eq!(cfg.node.broadcast_capacity, 65_536);
        assert_eq!((cfg.node.book_depth, cfg.node.max_books), (20, 16_384));
        assert_eq!(cfg.node.snapshot_interval_s, 60);
        assert_eq!(cfg.runtime.idle_strategy, "spin_then_yield");
        assert_eq!(
            (cfg.gateway.max_sessions, cfg.gateway.heartbeat_ms),
            (1200, 1000)
        );
        assert!(cfg.adapters.is_empty());

        for bad in [
            text.replace("127.0.0.1:1", "nowhere"),
            text.replace("name = 'n'", ""),
        ] {
            assert!(toml::from_str::<CoreConfig>(&bad).is_err());
        }
    }
}
