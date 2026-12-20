//! One local warning per interactive invocation, including commands that exec.
use crate::{CloudAccountCommand, CloudCommand, CloudPaymentCommand, Command};
use lastdb_node::cloud::billing_page;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;

pub(crate) struct Warning {
    pub(crate) after_ms: Option<u64>,
    pub(crate) page: &'static str,
}

impl Warning {
    pub(crate) fn text(&self) -> String {
        let page = self.page;
        let deadline = crate::cloud_cmds::deletion_warning(self.after_ms);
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

    pub(crate) fn print(&self) {
        if std::io::stderr().is_terminal() {
            let _ = writeln!(std::io::stderr().lock(), "{}", self.text());
        }
    }
}

pub(crate) fn shown_on_terminal() -> bool {
    std::io::stderr().is_terminal() && std::io::stdout().is_terminal()
}

pub(super) fn status(sync: Option<&lastdb_api::StatusCloudSync>) {
    if let Some(sync) = sync.filter(|s| s.sync_enabled && s.payment_failed) {
        Warning {
            after_ms: sync.billing_after_ms,
            page: billing_page(sync.environment.as_deref()),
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
