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
        let has = |f: &FeedEndpoint, names: &[&str]| names.iter().any(|name| f.name.contains(name));
        let definitions = ["_IDF_", "_INFO_RPL_"];
        let images = ["_MSS_", "_FO_TRADES_SNAP_", "_INDEX_SNAP_"];
        for names in [&definitions[..], &images] {
            assert!(config.feeds.iter().any(|f| has(f, names)));
        }
        let is_loop = |f: &FeedEndpoint| has(f, &definitions) || has(f, &images);
        assert!(config.feeds.iter().all(|f| f.replay == is_loop(f)));
    }
}

/// A wrong digit in one of the lines would be easy to miss.
#[test]
fn every_channel_has_two_lines_with_groups_of_their_own() {
    for config in [FOND, CURR, FORTS] {
        let config: FastAdapterConfig = toml::from_str(config).unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for feed in &config.feeds {
            assert!(seen.insert((feed.group, feed.port)), "{}", feed.name);
            // The lines of MOEX differ by 128 in the group and by 1000 in the port.
            let other = match feed.name.strip_suffix("_A") {
                Some(channel) => format!("{channel}_B"),
                None => continue,
            };
            let other = config.feeds.iter().find(|f| f.name == other).unwrap();
            let is_apart = |by: u32| u32::from(other.group) == u32::from(feed.group) + by;
            assert!(is_apart(128) || is_apart(128 << 8), "{}", feed.name);
            assert_eq!(other.port, feed.port + 1_000, "{}", feed.name);
        }
        assert_eq!(seen.len() % 2, 0);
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
