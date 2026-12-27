//! Protected DEV coordinator for owner-device direct R2 sync.
//! Callers opt in with `direct-r2-dev` and an explicitly enrolled owner.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use app_identity_crypto::{SigningKey, VerifyingKey};
use cloud_log_storage::{RegisteredStream, StreamRegistry, WriteReceipt, WriteTarget};

use super::metadata::MetadataIntent;
use super::navigation::{NavigationCache, RosterUpdate};
use super::registration::{check_directory, Registration};
use super::write::DirectWriter;
use super::{DirectRead, OwnerProgress, OwnerTurn};
use crate::host::Host;
use crate::log_sync::personal::direct_turn::StreamOutcome;

/// Spec-aligned DEV intervals. Metadata refresh is independent of bundle polling.
#[derive(Clone, Debug)]
pub struct DevSchedule {
    /// Active bundle polling while recent progress is observed.
    pub active: Duration,
    /// Short foreground mode for explicit DEV evaluation.
    pub foreground: Duration,
    /// Independent `latest`/`streams` refresh cadence.
    pub metadata: Duration,
    /// Upper bound for quiet exponential backoff between bundle turns.
    pub idle_max: Duration,
}

impl Default for DevSchedule {
    fn default() -> Self {
        Self {
            active: Duration::from_secs(30),
            foreground: Duration::from_secs(5),
            metadata: Duration::from_secs(10 * 60),
            idle_max: Duration::from_secs(10 * 60),
        }
    }
}

/// Durable journals the coordinator owns for one disposable owner database.
#[derive(Clone, Debug)]
pub struct DevPaths {
    pub bundle_journal: PathBuf,
    pub cursor_file: PathBuf,
    pub metadata_journal: PathBuf,
}

/// One bounded coordinator step. Callers sleep using [`DevStep::wait`] before the next wake.
#[derive(Clone, Debug)]
pub struct DevStep {
    pub bundles: usize,
    /// Verified peer files held during this step. Their file cursors did not move.
    pub blocked: usize,
    pub wait: Duration,
    /// Same-stream clone collision: local staged work is preserved and writing stops.
    pub clone_conflict: bool,
}

/// Construction inputs for one disposable owner database under an absolute DEV root.
pub struct DevDriverConfig {
    pub database_id: String,
    pub read: DirectRead,
    pub write: DirectWriter,
    pub attachment_relay: String,
    pub paths: DevPaths,
    pub schedule: DevSchedule,
    pub signing_key: SigningKey,
    pub content_key: [u8; 32],
}

/// Explicit owner-device DEV driver. Never selected by a network response.
pub struct DevDriver {
    database_id: String,
    read: DirectRead,
    write: DirectWriter,
    attachment_relay: String,
    paths: DevPaths,
    schedule: DevSchedule,
    navigation: NavigationCache,
    progress: OwnerProgress,
    content_key: [u8; 32],
    owner_verify: VerifyingKey,
    signing_key: SigningKey,
    quiet: BTreeMap<String, (Instant, Duration)>,
    foreground: bool,
    node_writer: Option<RegisteredStream>,
    held: BTreeSet<String>,
}

impl DevDriver {
    /// Build a coordinator for one verified disposable owner after a baseline is installed.
    ///
    /// # Errors
    /// Refuses a relative work root, a missing cursor journal, or a scope mismatch.
    pub fn open(config: DevDriverConfig) -> Result<Self, String> {
        require_dev_root(
            config
                .paths
                .cursor_file
                .parent()
                .ok_or("direct R2 DEV cursor journal needs a parent directory")?,
        )?;
        if config.schedule.active.is_zero()
            || config.schedule.foreground.is_zero()
            || config.schedule.metadata.is_zero()
            || config.schedule.idle_max < config.schedule.active
        {
            return Err("invalid direct R2 polling intervals".into());
        }
        let progress = OwnerProgress::load(&config.paths.cursor_file)?;
        let owner = cloud_log_storage::owner_locator(&config.signing_key.to_bytes());
        let navigation = NavigationCache::new(
            owner,
            config.database_id.clone(),
            progress.creation_id.clone(),
            progress.generation.clone(),
            config.schedule.metadata,
        )
        .with_floor(&config.paths.cursor_file);
        Ok(Self {
            database_id: config.database_id,
            read: config.read,
            write: config.write,
            attachment_relay: config.attachment_relay,
            paths: config.paths,
            schedule: config.schedule,
            navigation,
            progress,
            content_key: config.content_key,
            owner_verify: config.signing_key.verifying_key(),
            signing_key: config.signing_key,
            quiet: BTreeMap::new(),
            foreground: false,
            node_writer: None,
            held: BTreeSet::new(),
        })
    }

    /// Enter the short foreground polling mode until the next quiet stretch.
    pub fn wake_foreground(&mut self) {
        self.foreground = true;
        self.quiet.clear();
    }

    /// Current authenticated roster after the last successful metadata refresh.
    #[must_use]
    pub fn roster(&self) -> Option<&StreamRegistry> {
        self.navigation.current().map(|held| &held.roster)
    }

    pub(in crate::log_sync) fn latest(&self) -> Option<&cloud_log_storage::LatestSnapshot> {
        self.navigation.current()?.latest.as_ref()
    }

    /// Durable file-cursor journal the coordinator advances after confirmed bundles.
    #[must_use]
    pub fn progress(&self) -> &OwnerProgress {
        &self.progress
    }

    pub(super) fn resume_writer(&mut self, writer: RegisteredStream) {
        self.node_writer = Some(writer);
    }

    pub(super) fn relay(&self) -> &str {
        &self.attachment_relay
    }

    /// A fresh restore registers just its own stream. The initial snapshot
    /// already included the writer that created the database.
    pub(super) async fn admit_writer(
        &mut self,
        writer: RegisteredStream,
        restored: bool,
    ) -> Result<(), String> {
        if restored {
            self.refresh_metadata(true).await?;
            check_directory(&self.navigation, &self.progress, None)?;
            let journal = self
                .paths
                .cursor_file
                .with_file_name("direct-r2-registration.json");
            let request = Registration {
                database: &self.database_id,
                write: &self.write,
                signer: &self.signing_key,
                key: &self.content_key,
                progress: &self.progress,
            };
            let roster = self.roster().ok_or("missing direct R2 roster")?;
            request.publish(&journal, &writer, roster).await?;
        }
        self.resume_writer(writer);
        self.refresh_metadata(true).await
    }

    pub(super) fn download_status(&self) -> (u64, bool) {
        let tip = self
            .progress
            .streams
            .values()
            .filter(|cursor| {
                self.node_writer
                    .as_ref()
                    .is_none_or(|row| row.stream != cursor.stream)
            })
            .map(|cursor| cursor.next_mutation_seq.saturating_sub(1))
            .max()
            .unwrap_or(0);
        (tip, !self.held.is_empty())
    }

    /// Stage and publish one writer registration through the metadata intent journal.
    /// Bundle turns do not touch `streams` or `latest`.
    ///
    /// # Errors
    /// Refuses an unverified registry, conflicting stream binding, or unsettled CAS.
    pub async fn register_stream(
        &mut self,
        writer: RegisteredStream,
    ) -> Result<Option<WriteReceipt>, String> {
        self.refresh_metadata(true).await?;
        let Some(update) =
            self.navigation
                .prepare_registration(writer, &self.signing_key, &self.content_key)?
        else {
            return Ok(None);
        };
        let receipt = self.publish_metadata(update).await?;
        self.refresh_metadata(true).await?;
        Ok(Some(receipt))
    }

    /// Publish exact staged metadata bytes. Retries reuse the intent without rebuilding.
    ///
    /// # Errors
    /// Refuses a mismatched unsettled intent or an unsettled write.
    pub async fn publish_metadata(&self, update: RosterUpdate) -> Result<WriteReceipt, String> {
        if self.node_writer.is_some() || self.navigation.uses_directory() {
            return Err("only the service may publish direct R2 directory objects".into());
        }
        if !matches!(
            update.target,
            WriteTarget::Streams { .. } | WriteTarget::Latest { .. } | WriteTarget::Grants { .. }
        ) {
            return Err("direct R2 DEV driver only publishes streams or latest metadata".into());
        }
        let intent = MetadataIntent::stage(
            &self.paths.metadata_journal,
            update.target,
            update.condition,
            &update.bytes,
        )?;
        intent
            .publish(&self.paths.metadata_journal, &self.write)
            .await
    }

    /// Refresh navigation when due, then run one owner turn against the verified roster.
    /// Wake and pending publications refresh metadata once. Quiet misses do not.
    ///
    /// # Errors
    /// Surfaces transport, verification, and clone-collision stops. Local staged work stays.
    pub async fn step(&mut self, host: &Host, wake: bool) -> Result<DevStep, String> {
        if wake {
            self.wake_foreground();
        }
        let pending = if self.node_writer.is_none() {
            MetadataIntent::load(&self.paths.metadata_journal)?
        } else {
            None
        };
        let due_metadata = self.navigation.remaining().is_zero();
        let refresh = self.foreground || pending.is_some() || due_metadata;
        if let Some(pending) = pending {
            pending
                .publish(&self.paths.metadata_journal, &self.write)
                .await?;
        }
        // An authenticated empty baseline is ordinary idle state, not a known gap.
        self.refresh_metadata(refresh).await?;
        let roster = self
            .navigation
            .current()
            .ok_or("direct R2 DEV driver has no verified stream roster")?
            .roster
            .clone();
        let turn = OwnerTurn {
            database_id: &self.database_id,
            read: &self.read,
            write: &self.write,
            attachment_relay: &self.attachment_relay,
            journal: &self.paths.bundle_journal,
            cursor_file: &self.paths.cursor_file,
        };
        let now = Instant::now();
        let quiet = &self.quiet;
        let due = |id: &str| {
            quiet
                .get(id)
                .is_none_or(|(last, wait)| now.duration_since(*last) >= *wait)
        };
        match turn.run_due(host, &roster, &mut self.progress, due).await {
            Ok(results) => {
                let blocked = results
                    .iter()
                    .filter(|(_, state)| *state == StreamOutcome::Blocked)
                    .count();
                // Other peers have had their turn. Check for newly registered
                // dependencies or a newer checkpoint without skipping this file.
                if blocked > 0 && !refresh {
                    self.refresh_metadata(true).await?;
                }
                Ok(DevStep {
                    bundles: results
                        .iter()
                        .filter(|(_, state)| *state == StreamOutcome::Advanced)
                        .count(),
                    blocked,
                    wait: self.next_wait(results),
                    clone_conflict: false,
                })
            }
            Err(error) if error.contains("staged work preserved") => Ok(DevStep {
                bundles: 0,
                blocked: 0,
                wait: self.schedule.idle_max,
                clone_conflict: true,
            }),
            Err(error) => Err(error),
        }
    }

    async fn refresh_metadata(&mut self, immediate: bool) -> Result<(), String> {
        self.navigation
            .refresh(&self.read, &self.content_key, &self.owner_verify, immediate)
            .await?;
        if let Some(writer) = &self.node_writer {
            check_directory(&self.navigation, &self.progress, Some(writer))?;
        }
        Ok(())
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

/// Require the coordinator journals to live under an explicit DEV work directory.
///
/// # Errors
/// Refuses a relative or empty root.
pub fn require_dev_root(root: &Path) -> Result<(), String> {
    if root.as_os_str().is_empty() || !root.is_absolute() {
        return Err("direct R2 DEV driver requires an absolute work directory".into());
    }
    Ok(())
}
