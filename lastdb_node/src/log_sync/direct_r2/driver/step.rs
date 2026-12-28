//! Finish a settled owner turn: count outcomes, refresh blocked peers, and choose the next wait.

use std::time::{Duration, Instant};

use super::super::driver_types::DevStep;
use super::super::reader::StreamOutcome;
use super::DevDriver;
use crate::host::Host;

impl DevDriver {
    pub(super) async fn complete_due(
        &mut self,
        host: &Host,
        results: Vec<(String, StreamOutcome)>,
        moderate_wait: Option<Duration>,
        refresh: bool,
    ) -> Result<DevStep, String> {
        let blocked = results
            .iter()
            .filter(|(_, state)| *state == StreamOutcome::Blocked)
            .count();
        let bundles = results
            .iter()
            .filter(|(_, state)| *state == StreamOutcome::Advanced)
            .count();
        // Other peers have had their turn. Check for newly registered
        // dependencies or a newer checkpoint without skipping this file.
        if blocked > 0 && !refresh {
            self.refresh_metadata(true).await?;
        }
        let mut wait = self.next_wait(results);
        if let Some(due) = moderate_wait {
            wait = wait.min(due);
        }
        if blocked == 0 && !self.shared && self.navigation.uses_directory() {
            if let Some(again) = self.renew(host).await {
                wait = wait.min(again);
            }
        }
        Ok(DevStep {
            bundles,
            blocked,
            wait,
            clone_conflict: false,
        })
    }

    // A successful stream is due again after all its peers have had a turn.
    // A miss delays just that stream. Neither state changes a durable cursor.
    fn next_wait(&mut self, results: Vec<(String, StreamOutcome)>) -> Duration {
        let now = Instant::now();
        let mut wait = self.navigation.remaining().min(self.schedule.idle_max);
        for (id, state) in results {
            if state == StreamOutcome::Blocked {
                self.held.insert(id.clone());
            } else {
                self.held.remove(&id);
            }
            if state == StreamOutcome::Advanced {
                self.quiet.remove(&id);
                wait = Duration::ZERO;
                continue;
            }
            if state == StreamOutcome::Blocked {
                // Retry at active cadence, never spin on a paused file or
                // double its delay as though the peer had nothing to publish.
                self.quiet.insert(id, (now, self.schedule.active));
                continue;
            }
            let delay = match self.quiet.get(&id) {
                // An early local spool check must not push out its deadline.
                Some((last, prior)) if now.duration_since(*last) < *prior => continue,
                Some((_, prior)) if *prior >= self.schedule.active => {
                    prior.saturating_mul(2).min(self.schedule.idle_max)
                }
                _ if self.foreground => self.schedule.foreground,
                _ => self.schedule.active,
            };
            self.quiet.insert(id, (now, delay));
        }
        self.foreground = false;
        for (last, delay) in self.quiet.values() {
            wait = wait.min(delay.saturating_sub(now.duration_since(*last)));
        }
        wait
    }
}
