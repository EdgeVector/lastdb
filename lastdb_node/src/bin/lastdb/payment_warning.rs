//! One local warning per interactive invocation, including commands that exec.
use crate::{CloudAccountCommand, CloudCommand, CloudPaymentCommand, Command};
use lastdb_node::cloud::billing_page;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;

/// What an interactive command says about LastDB Cloud billing.
pub(crate) enum Warning {
    PaymentFailed {
        after_ms: Option<u64>,
        page: &'static str,
    },
    /// The free months ended with no subscription. Transfers are held.
    FreeEnded { after_ms: Option<u64> },
    /// A reminder shortly before the free months end. Sync still runs.
    FreeEnding { until_ms: u64 },
}

impl Warning {
    pub(crate) fn text(&self) -> String {
        match self {
            Self::PaymentFailed { after_ms, page } => {
                let deadline = crate::cloud_cmds::deletion_warning(*after_ms);
                let risk = if deadline.is_empty() {
                    " Cloud copies may be deleted after 30 days of nonpayment."
                } else {
                    deadline.as_str()
                };
                format!(
                    "WARNING: Payment failed. CLOUD SYNC PAUSED. Local changes stay queued.{risk}\n\
                     Fix payment: {page}\n\
                     Owner: run 'lastdb cloud payment portal' for this home, then 'lastdb cloud payment status'.\n\
                     Stop syncing and silence reminders here: 'lastdb cloud sync off' (billing continues)."
                )
            }
            Self::FreeEnded { after_ms } => {
                let risk = crate::cloud_cmds::free_deletion_warning(*after_ms);
                format!(
                    "WARNING: Your free LastDB Cloud months ended. CLOUD SYNC PAUSED. Local changes stay queued.{risk}\n\
                     Owner: run 'lastdb cloud payment checkout' for this home to restore sync, then 'lastdb cloud payment status'.\n\
                     Stop syncing and silence reminders here: 'lastdb cloud sync off' (the deletion date still applies)."
                )
            }
            Self::FreeEnding { until_ms } => crate::cloud_cmds::free_reminder(*until_ms),
        }
    }

    pub(crate) fn print(&self) {
        if std::io::stderr().is_terminal() {
            let _ = writeln!(std::io::stderr().lock(), "{}", self.text());
        }
    }
}

pub(crate) fn shown_on_terminal() -> bool {
    std::io::stderr().is_terminal() && std::io::stdout().is_terminal()
}

/// True when the status says the free months ended: a hold with a deletion date that no
/// failed payment explains.
pub(crate) fn free_ended(sync: &lastdb_api::StatusCloudSync) -> bool {
    !sync.payment_failed && sync.payment_hold && sync.billing_after_ms.is_some()
}

pub(super) fn status(sync: Option<&lastdb_api::StatusCloudSync>) {
    let Some(sync) = sync.filter(|s| s.sync_enabled) else {
        return;
    };
    if sync.payment_failed {
        Warning::PaymentFailed {
            after_ms: sync.billing_after_ms,
            page: billing_page(sync.environment.as_deref()),
        }
        .print();
    } else if free_ended(sync) {
        Warning::FreeEnded {
            after_ms: sync.billing_after_ms,
        }
        .print();
    }
}

pub(super) fn interactive(data_dir: Option<PathBuf>, command: Option<&Command>) {
    if !std::io::stderr().is_terminal() || crate::app_sandbox::caller_is_sandboxed() {
        return;
    }
    // These commands report fresh state themselves. Never print a cached
    // overdue reminder immediately before reporting a successful renewal.
    match command {
        Some(Command::Mcp { .. } | Command::Status { .. }) => return,
        Some(Command::Cloud(CloudCommand::Account(action))) => match action {
            CloudAccountCommand::Payment(CloudPaymentCommand::Status { .. }) => return,
            CloudAccountCommand::Sync { mode, .. } if mode == "off" => return,
            _ => {}
        },
        _ => {}
    }
    let Ok((_, socket)) = crate::resolve_client_home_and_socket(data_dir) else {
        return;
    };
    if let Some(warning) = crate::Client::at(socket).payment_warning() {
        warning.print();
    }
}
