//! The example configs.

use hw_types::SourceId;

use crate::channel::Role;
use crate::channels::{Channels, FeedEndpoint};
use crate::config::FastAdapterConfig;

const HUB: &str = include_str!("../../../deploy/highway.moex-fast.toml");
const FOND: &str = include_str!("../../../deploy/moex-fast-asts-fond.toml");
const CURR: &str = include_str!("../../../deploy/moex-fast-asts-curr.toml");
const FORTS: &str = include_str!("../../../deploy/moex-fast-spectra-forts.toml");

/// `hw-core` makes the ring files, so the adapter has nowhere to write without an entry there.
#[test]
fn hw_core_has_a_ring_for_every_example_config() {
    let hub: toml::Value = toml::from_str(HUB).unwrap();
    let rings = hub["adapters"].as_array().unwrap();
    for (config, source) in [
        (FOND, SourceId::FastAstsFond),
        (CURR, SourceId::FastAstsCurr),
        (FORTS, SourceId::FastSpectraFut),
    ] {
        let config: FastAdapterConfig = toml::from_str(config).unwrap();
        let of_config = |ring: &&toml::Value| ring["shm_path"].as_str() == config.shm_path.to_str();
        let ring = rings.iter().find(of_config).expect("no ring");
        let source_id = ring["source_id"].as_integer();
        assert_eq!(source_id, Some(i64::from(source as u16)));
        let hub_depth = hub["node"]["book_depth"].as_integer();
        assert_eq!(hub_depth, i64::try_from(config.book_depth).ok());
        let has_definitions =
            |f: &FeedEndpoint| f.name.contains("_IDF_") || f.name.contains("_INFO_");
        assert!(config.feeds.iter().any(has_definitions));
        assert!(config.feeds.iter().all(|f| f.replay == has_definitions(f)));
    }
}

#[test]
fn every_example_config_recovers_its_books_from_both_lines() {
    for config in [FOND, CURR, FORTS] {
        let config: FastAdapterConfig = toml::from_str(config).unwrap();
        let channels = Channels::new(&config.feeds).unwrap();
        for role in [Role::Book, Role::Snapshot] {
            let lines = (0..config.feeds.len()).filter(|&f| channels.role(f) == Some(role));
            assert_eq!(lines.count(), 2, "{role:?}");
        }
    }
}
