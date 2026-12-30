//! What a message of a channel does.

use super::{
    lookup, lost, news, positions, summary, Duration, End, Job, News, Output, RawValue, Result,
    Session,
};

impl Session {
    /// A message of a channel.
    pub(super) fn notice(&mut self, channel: &str, data: &RawValue) -> Result<(), End> {
        let after = self.pace.after_news;
        self.number = self.number.saturating_add(1);
        let mark = self.number;
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return Ok(());
        };
        let Some(news) = news(channel, data) else {
            table.report("a message of a channel is not understood".to_string());
            link.load_both(after);
            return Ok(());
        };
        match news {
            News::Positions(rows) => return self.positions_told(&rows, mark),
            News::Portfolio(row) => match lookup(&self.api, |lookup| summary(row, lookup)) {
                Some(coin) if link.is_loaded() => self.book.coin_message(table, coin, mark),
                Some(_) => link.is_early = true,
                None => {
                    table.report("a balance of a message is not understood".to_string());
                    link.load_soon(Job::Balances, after);
                }
            },
            News::LoadAgain => link.load_both(after),
            News::Hidden => table
                .report("there are isolated positions that this program cannot see".to_string()),
            News::Maintenance => {
                let wait = Duration::from_secs(30);
                return Err(End::Wait(
                    wait,
                    "the exchange is in maintenance".to_string(),
                ));
            }
            News::Nothing => {}
        }
        Ok(())
    }

    fn positions_told(&mut self, rows: &[&RawValue], mark: u64) -> Result<(), End> {
        let after = self.pace.after_news;
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return Ok(());
        };
        let parsed = lookup(&self.api, |lookup| positions(rows, &link.uid, lookup));
        let parsed = parsed.map_err(|_| lost("a position is about another account"))?;
        if parsed.has_unknown {
            self.api.shared.instruments.want();
        }
        if parsed.has_spot {
            link.load_soon(Job::Balances, after);
        }
        link.load_soon(Job::Positions, after);
        if link.is_loaded() {
            self.book.position_message(table, parsed, mark);
        } else {
            link.is_early = true;
        }
        Ok(())
    }
}
