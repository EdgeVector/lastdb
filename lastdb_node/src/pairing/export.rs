//! Seal this node's identity into the new device's one mailbox object.

use std::path::Path;

use serde::Serialize;

use super::bundle::seal_export;
use super::code::{now_ms, parse_payload};
use super::{require_enabled, transfer};

#[derive(Serialize)]
pub struct ExportReport {
    pub address: String,
    pub bytes: usize,
}

pub async fn export(home: &Path, payload: &str) -> Result<ExportReport, String> {
    require_enabled()?;
    let (address, recipient, expires_at_ms) = parse_payload(payload)?;
    if now_ms()? >= expires_at_ms {
        return Err("pairing code expired".into());
    }
    let seed = crate::offline_home::read_home_identity_seed(home)?
        .ok_or_else(|| "home has no identity.key".to_string())?;
    let object = seal_export(home, &seed, address, recipient, expires_at_ms)?;
    transfer::put(home, &address, &object).await?;
    Ok(ExportReport {
        address: address.hex(),
        bytes: object.len(),
    })
}
