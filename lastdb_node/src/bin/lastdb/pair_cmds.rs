//! Owner CLI for device pairing. It never opens the app socket.

use std::path::PathBuf;

use clap::Subcommand;
use lastdb_node::host::resolve_home;
use lastdb_node::pairing;
use serde::Serialize;

#[derive(Subcommand, Debug)]
pub(crate) enum PairCommand {
    /// Show a QR code that pairs a phone with this node.
    ///
    /// The phone scans it and gets a copy of this node's identity. The code is
    /// a secret for its 5 minutes, like the recovery phrase, and opens once.
    /// The phone stops using the identity, and wipes its copy, after `--for`.
    Qr {
        /// How long the phone stays paired: 30d, 12h, 90m (at most 365d).
        #[arg(long = "for", default_value = "30d")]
        keep_for: String,
        /// Print one JSON line with the code, then one when the phone took it.
        #[arg(long)]
        json: bool,
        /// Print the code and return without waiting for the phone.
        #[arg(long)]
        no_wait: bool,
    },
    /// Show this device's pairing code. The code holds no secrets.
    ShowCode {
        #[arg(long)]
        json: bool,
    },
    /// Seal this node's identity into the mailbox named by the new device's code.
    Export {
        payload: String,
        #[arg(long)]
        json: bool,
    },
    /// Open a pairing object. `--preview` prints the node; `--commit` installs it.
    Import {
        payload: String,
        /// Print the node name and fingerprint without writing this home.
        #[arg(long)]
        preview: bool,
        /// Write the paired identity and a fresh device id.
        #[arg(long)]
        commit: bool,
        /// The fingerprint `--preview` printed.
        #[arg(long)]
        confirm: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Seal a non-secret canary under the reserved pairing namespace.
    SealCanary {
        #[arg(long)]
        json: bool,
    },
}

pub(crate) fn run(data_dir: Option<PathBuf>, cmd: PairCommand) -> Result<(), String> {
    let home = resolve_home(data_dir)?;
    match cmd {
        PairCommand::Qr {
            keep_for,
            json,
            no_wait,
        } => qr(&home, &keep_for, json, no_wait),
        PairCommand::ShowCode { json } => print_code(pairing::show_code(&home)?, json),
        PairCommand::Export { payload, json } => print_json(
            crate::block_on("pairing export", pairing::export(&home, &payload))?,
            json,
        ),
        PairCommand::Import {
            payload,
            preview,
            commit,
            confirm,
            json,
        } => import(&home, &payload, preview, commit, confirm, json),
        PairCommand::SealCanary { json } => {
            let object = pairing::seal_canary(&home)?;
            if json {
                print_value(&Canary { object })
            } else {
                println!("{object}");
                Ok(())
            }
        }
    }
}

fn qr(home: &std::path::Path, keep_for: &str, json: bool, no_wait: bool) -> Result<(), String> {
    let ttl = pairing::qr::parse_device_ttl(keep_for)?;
    let shown = crate::block_on("pairing qr", pairing::qr::show_qr(home, ttl))?;
    if json {
        print_value(&QrLine {
            qr: shown.qr.as_str(),
            address: &shown.address,
            fingerprint: &shown.fingerprint,
            exp_ms: shown.exp_ms,
            device_expires_ms: shown.device_expires_ms,
        })?;
    } else {
        println!("{}", render_qr(shown.qr.as_str())?);
        println!("Scan this with Last Social on your phone: Settings, Pair with my node.");
        println!("Node fingerprint: {}", shown.fingerprint);
        println!(
            "This code is valid for 5 minutes and works once. Do not share or photograph it."
        );
        println!(
            "The phone stays paired for {}, then forgets this node.",
            human_span(ttl)
        );
    }
    if no_wait {
        return Ok(());
    }
    let paired = crate::block_on(
        "pairing qr wait",
        wait_for_phone(home, &shown.address, shown.exp_ms),
    )?;
    if json {
        print_value(&QrDone { paired })?;
    } else if paired {
        println!("Paired. The phone has this node's identity.");
    } else {
        println!("The code expired before a phone took it. It was deleted.");
    }
    if paired {
        Ok(())
    } else {
        Err("pairing code expired".into())
    }
}

/// Wait until the phone commits (it deletes the object) or the code expires.
/// One mailbox read per second; an expired object is deleted.
async fn wait_for_phone(
    home: &std::path::Path,
    address: &str,
    exp_ms: u64,
) -> Result<bool, String> {
    loop {
        if pairing::qr::taken(home, address).await? {
            return Ok(true);
        }
        if now_ms() >= exp_ms {
            pairing::qr::withdraw(home, address).await?;
            return Ok(false);
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

fn render_qr(text: &str) -> Result<String, String> {
    use qrcode::render::unicode::Dense1x2;
    let code = qrcode::QrCode::with_error_correction_level(text.as_bytes(), qrcode::EcLevel::M)
        .map_err(|error| format!("cannot draw the pairing QR code: {error}"))?;
    Ok(code
        .render::<Dense1x2>()
        .dark_color(Dense1x2::Light)
        .light_color(Dense1x2::Dark)
        .quiet_zone(true)
        .build())
}

fn human_span(ms: u64) -> String {
    const MINUTE: u64 = 60 * 1000;
    const HOUR: u64 = 60 * MINUTE;
    const DAY: u64 = 24 * HOUR;
    if ms.is_multiple_of(DAY) {
        format!("{} days", ms / DAY)
    } else if ms.is_multiple_of(HOUR) {
        format!("{} hours", ms / HOUR)
    } else {
        format!("{} minutes", ms / MINUTE)
    }
}

fn import(
    home: &std::path::Path,
    payload: &str,
    preview: bool,
    commit: bool,
    confirm: Option<String>,
    json: bool,
) -> Result<(), String> {
    match (preview, commit) {
        (true, false) => print_json(
            crate::block_on("pairing preview", pairing::preview(home, payload))?,
            json,
        ),
        (false, true) => {
            let confirm = confirm.ok_or_else(|| {
                "pairing import --commit requires --confirm <fingerprint>".to_string()
            })?;
            print_json(
                crate::block_on("pairing commit", pairing::commit(home, payload, &confirm))?,
                json,
            )
        }
        _ => Err("pairing import requires exactly one of --preview or --commit".into()),
    }
}

fn print_code(payload: String, json: bool) -> Result<(), String> {
    if json {
        print_value(&Code { payload })
    } else {
        println!("{payload}");
        Ok(())
    }
}

fn print_json<T: Serialize>(value: T, json: bool) -> Result<(), String> {
    let text = if json {
        serde_json::to_string(&value)
    } else {
        serde_json::to_string_pretty(&value)
    };
    println!("{}", text.map_err(|error| error.to_string())?);
    Ok(())
}

fn print_value<T: Serialize>(value: &T) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|error| error.to_string())?
    );
    Ok(())
}

#[derive(Serialize)]
struct QrLine<'a> {
    qr: &'a str,
    address: &'a str,
    fingerprint: &'a str,
    exp_ms: u64,
    device_expires_ms: u64,
}

#[derive(Serialize)]
struct QrDone {
    paired: bool,
}

#[derive(Serialize)]
struct Code {
    payload: String,
}

#[derive(Serialize)]
struct Canary {
    object: String,
}
