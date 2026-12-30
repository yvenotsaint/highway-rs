//! What a good or bad answer does.

use super::{
    action, end_of, info, lookup, lost, positions, summaries, summary, warn, Action, Answer,
    Deserialize, End, Instant, Job, Output, Part, RawValue, Refusal, Result, Session, Stamp,
    FAILURES,
};

impl Session {
    pub(super) fn answer(&mut self, answer: Answer) -> Result<(), End> {
        let pending = self
            .link
            .as_mut()
            .and_then(|l| l.pending.remove(&answer.id));
        let Some(pending) = pending else {
            warn!(
                "[{}] an answer without a waiting request; ignored",
                self.api.name
            );
            return Ok(());
        };
        let (job, id) = (pending.job, answer.id);
        match answer.result {
            Ok(result) => self.take(job, &result, id, pending.asked),
            Err(error) => self.error(job, &error),
        }
    }

    fn error(&mut self, job: Job, error: &Refusal) -> Result<(), End> {
        let method = job.method();
        let reason = format!("{} failed with code {}", method.name(), error.code);
        let is_fatal = match job {
            // For one currency, only what is wrong with the whole login matters; else the
            // coin stays stale and is asked for again.
            Job::Proof(_) => matches!(
                action(error.code),
                Action::Reconnect
                    | Action::Refused
                    | Action::Unauthorized
                    | Action::Rights
                    | Action::Maintenance
                    | Action::TooMany
            ),
            // The loads are enough without a stream.
            Job::Subscribe => matches!(action(error.code), Action::Reconnect | Action::TooMany),
            Job::Test | Job::Time | Job::Check | Job::Locks | Job::Positions | Job::Balances => {
                true
            }
        };
        match end_of(method, error).filter(|_| is_fatal) {
            Some(end) => Err(end),
            None => self.failed(job, &reason),
        }
    }

    /// A call has brought no result.
    pub(super) fn failed(&mut self, job: Job, reason: &str) -> Result<(), End> {
        warn!("[{}] {job:?}: {reason}", self.api.name);
        let Some(link) = &mut self.link else {
            return Ok(());
        };
        if let Some(schedule) = link.schedules.get_mut(&job) {
            schedule.failed();
        }
        let count = link.failures.entry(job.clone()).or_default();
        *count = count.saturating_add(1);
        let is_last = *count >= FAILURES;
        if let Output::Account(table) = &mut self.output {
            match &job {
                Job::Positions => self.book.positions_failed(table),
                Job::Proof(currency) => {
                    self.book.prove(table, currency, None, 0);
                    self.book.proof_failed(currency, self.pace.proof_retry);
                }
                Job::Subscribe
                | Job::Test
                | Job::Time
                | Job::Check
                | Job::Locks
                | Job::Balances => {}
            }
        }
        match job {
            // The last measured time is still good.
            // A single currency never ends the connection.
            Job::Subscribe | Job::Test | Job::Time | Job::Locks | Job::Proof(_) => Ok(()),
            Job::Check | Job::Positions | Job::Balances if is_last => Err(End::Lost(format!(
                "{job:?} failed {FAILURES} times in a row"
            ))),
            Job::Check | Job::Positions | Job::Balances => Ok(()),
        }
    }

    fn succeeded(&mut self, job: &Job) {
        let used = self.api.budget.used_percent();
        let Some(link) = &mut self.link else {
            return;
        };
        link.failures.remove(job);
        if let Some(schedule) = link.schedules.get_mut(job) {
            schedule.succeeded(used);
        }
        let unknown = self.api.shared.directory.unknown_count();
        if let Output::Account(table) = &mut self.output {
            table.set_unknown_codes(unknown);
        }
    }

    /// A good answer.
    fn take(&mut self, job: Job, result: &RawValue, id: u64, asked: Instant) -> Result<(), End> {
        // Newer than every message so far, for what is put together from one and an answer.
        self.number = self.number.saturating_add(1);
        let stamp = Stamp {
            mark: id,
            asked,
            newest: self.number,
            accept_anyway: self.pace.accept_anyway,
        };
        let is_understood = match &job {
            Job::Test => true,
            Job::Subscribe => self.subscribed(result),
            Job::Time => self.api.set_time(result, asked).is_ok(),
            Job::Check => return self.checked(&job, result),
            Job::Locks => self.locks(result),
            Job::Positions => self.take_positions(result, stamp)?,
            Job::Balances => self.take_balances(result, stamp),
            Job::Proof(currency) => self.take_proof(currency, result, id),
        };
        if is_understood {
            self.succeeded(&job);
            Ok(())
        } else {
            self.failed(job, "the answer is not understood")
        }
    }

    fn checked(&mut self, job: &Job, result: &RawValue) -> Result<(), End> {
        let checked = self.api.check_keys(result);
        checked.map_err(|problem| End::Refused(problem.to_string()))?;
        if let Some(link) = &mut self.link {
            link.checked = Instant::now();
        }
        self.succeeded(job);
        Ok(())
    }

    /// A channel that is missing is not an error of the exchange, but must be told.
    fn subscribed(&mut self, result: &RawValue) -> bool {
        let Some(link) = &self.link else {
            return true;
        };
        let Ok(accepted) = serde_json::from_str::<Vec<String>>(result.get()) else {
            return false;
        };
        for channel in &link.channels {
            if !accepted.iter().any(|name| name == channel) {
                let name = &self.api.name;
                warn!("[{name}] the channel {channel} is refused; the loads go on");
            }
        }
        true
    }

    /// Locks are only told in the log.
    fn locks(&mut self, result: &RawValue) -> bool {
        // ASSUMED: a lock is named by `currency` and `locked` or `enabled`.
        #[derive(Deserialize)]
        struct Lock {
            currency: String,
            #[serde(alias = "enabled")]
            locked: bool,
        }
        let Ok(locks) = serde_json::from_str::<Vec<Lock>>(result.get()) else {
            return false;
        };
        let is_name = |name: &str| name.bytes().all(|byte| byte.is_ascii_alphanumeric());
        for lock in locks.iter().filter(|l| l.locked && is_name(&l.currency)) {
            info!(
                "[{}] {} is locked at the exchange",
                self.api.name, lock.currency
            );
        }
        true
    }

    fn take_positions(&mut self, result: &RawValue, at: Stamp) -> Result<bool, End> {
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return Ok(true);
        };
        let Ok(rows) = serde_json::from_str::<Vec<&RawValue>>(result.get()) else {
            return Ok(false);
        };
        let parsed = lookup(&self.api, |lookup| positions(&rows, &link.uid, lookup));
        let parsed = parsed.map_err(|_| lost("a position is about another account"))?;
        if parsed.has_unknown {
            self.api.shared.instruments.want();
        }
        let was_loaded = link.is_loaded();
        let corrections = self.book.positions(table, parsed, at);
        link.got(Part::Positions);
        self.was_unauthorized &= !link.is_loaded();
        // Expiry, delivery and transfers can come without a message, so no new connection.
        if was_loaded && corrections.sizes > 0 {
            self.untold = self.untold.saturating_add(corrections.sizes);
            let (name, count) = (&self.api.name, self.untold);
            info!("[{name}] sizes that no message has told, so far: {count}");
        }
        let is_unsettled = !table.is_loaded() || table.is_in_doubt(Part::Positions);
        if is_unsettled {
            self.hurry(&Job::Positions);
        }
        if corrections.reopened > 0 {
            warn!(
                "[{}] positions came back after they were closed",
                self.api.name
            );
        }
        Ok(true)
    }

    fn take_balances(&mut self, result: &RawValue, at: Stamp) -> bool {
        #[derive(Deserialize)]
        struct Answer<'a> {
            #[serde(borrow)]
            summaries: Vec<&'a RawValue>,
        }
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return true;
        };
        let Ok(answer) = serde_json::from_str::<Answer<'_>>(result.get()) else {
            return false;
        };
        let parsed = lookup(&self.api, |lookup| summaries(&answer.summaries, lookup));
        let places = self.api.shared.settings.places("USDC");
        for currency in self.book.balances(table, parsed, at, places) {
            let job = Job::Proof(currency);
            let is_asked = link.pending.values().any(|p| p.job == job);
            let is_due = self.book.may_ask(job.currency());
            if is_due && !is_asked && !link.queue.contains(&job) {
                link.queue.push_back(job);
            }
        }
        link.got(Part::Balances);
        self.was_unauthorized &= !link.is_loaded();
        true
    }

    fn take_proof(&mut self, currency: &str, result: &RawValue, mark: u64) -> bool {
        let Output::Account(table) = &mut self.output else {
            return true;
        };
        let coin = lookup(&self.api, |lookup| summary(result, lookup));
        let is_understood = coin
            .as_ref()
            .is_some_and(|coin| coin.name == currency && coin.values.is_some());
        self.book.prove(table, currency, coin, mark);
        is_understood
    }
}
