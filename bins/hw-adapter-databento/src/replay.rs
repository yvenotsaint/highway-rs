#![forbid(unsafe_code)]

//! Data from files: JSON lines in the adapter's own format, or files of Databento.

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use anyhow::{bail, Context, Result};
use dbn::decode::{DbnMetadata, DecodeRecordRef, DynDecoder};
use dbn::VersionUpgradePolicy;
use hw_crypto::{CryptoShmPublisher, REPLAY_PATIENCE};
use hw_ring::ShmSpscProducer;

use crate::feed::Feed;
use crate::mapper::{DatabentoMapper, DbnEvent};
use crate::options::Cli;
use crate::plan::Plan;

/// The first bytes of a DBN file, without and with compression.
const DBN: &[u8] = b"DBN";
const ZSTD: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Publish the files of `cli` one after the other.
pub(crate) fn play(cli: &Cli, ring: ShmSpscProducer) -> Result<()> {
    let kinds = cli.replay.iter().map(|path| is_dbn(path));
    let kinds = kinds.collect::<Result<Vec<_>>>()?;
    if kinds.iter().all(|is_dbn| *is_dbn) {
        return play_dbn(cli, ring);
    }
    if kinds.iter().any(|is_dbn| *is_dbn) {
        bail!("--replay cannot mix DBN files and JSON lines");
    }
    let mut mapper = DatabentoMapper::new(ring);
    for path in &cli.replay {
        play_lines(path, &mut mapper).with_context(|| format!("in {}", path.display()))?;
    }
    Ok(())
}

fn is_dbn(path: &Path) -> Result<bool> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut start = Vec::new();
    file.take(4).read_to_end(&mut start)?;
    Ok(start.starts_with(DBN) || start == ZSTD)
}

fn play_lines(path: &Path, mapper: &mut DatabentoMapper) -> Result<()> {
    for line in BufReader::new(File::open(path)?).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let event: DbnEvent = serde_json::from_str(&line)?;
        mapper.on_event(event);
        mapper.heartbeat(REPLAY_PATIENCE);
    }
    Ok(())
}

fn play_dbn(cli: &Cli, ring: ShmSpscProducer) -> Result<()> {
    let mut ring = Some(ring);
    let mut feed = None;
    let mut dataset = String::new();
    for path in &cli.replay {
        let context = || format!("in {}", path.display());
        let mut decoder =
            DynDecoder::from_file(path, VersionUpgradePolicy::UpgradeToV3).with_context(context)?;
        let metadata = decoder.metadata();
        let plan = match (cli.named_plan()?, metadata.schema) {
            (Some(named), _) => named,
            (None, Some(schema)) => Plan::parse(schema.as_str()).with_context(context)?,
            (None, None) => cli.plan()?,
        };
        if let Some(ring) = ring.take() {
            dataset.clone_from(&metadata.dataset);
            let market = cli.market(Some(&dataset), &plan)?;
            let publisher = CryptoShmPublisher::from_shm(ring, market.source);
            feed = Some(Feed::new(publisher, market, plan.clone(), cli.choice()?));
        }
        if dataset != metadata.dataset {
            bail!("{} is of another dataset than {dataset}", path.display());
        }
        if let Some(feed) = &mut feed {
            feed.begin_file(plan);
            play_records(&mut decoder, feed).with_context(context)?;
        }
    }
    Ok(())
}

fn play_records(decoder: &mut impl DecodeRecordRef, feed: &mut Feed) -> Result<()> {
    while let Some(record) = decoder.decode_record_ref()? {
        // Errors and signs of life of the session that was recorded.
        drop(feed.on_record(record));
        feed.publisher().flush(REPLAY_PATIENCE);
    }
    feed.publisher().heartbeat();
    Ok(())
}
