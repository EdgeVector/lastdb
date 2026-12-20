//! A repair changes where a file is read, never the winner of the file slot.
//! Keep that distinction in the row carried by every database snapshot.
use super::ReplayStampRow;

const SOURCE: &str = "repair_source";
#[derive(serde::Deserialize, serde::Serialize)]
struct Repair {
    source: ReplayStampRow,
    target: Option<ReplayStampRow>,
}

const INVALID: &str = "invalid repaired file position";

fn valid(source: &ReplayStampRow) -> bool {
    source.seq != 0
        && source.extra.is_empty()
        && [&source.signer, &source.stream].into_iter().all(|key| {
            key.len() == 64
                && key
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

impl ReplayStampRow {
    /// Whether opening this attachment requires a reader that understands repairs.
    #[must_use]
    pub fn has_repair_source(&self) -> bool {
        self.extra.contains_key(SOURCE)
    }

    fn repair(&self) -> Result<Option<Repair>, String> {
        let Some(raw) = self.extra.get(SOURCE) else {
            return Ok(None);
        };
        let repair: Repair = serde_json::from_value(raw.clone()).map_err(|_| INVALID)?;
        if !valid(&repair.source) || repair.target.as_ref().is_some_and(|t| !valid(t)) {
            return Err(INVALID.to_owned());
        }
        Ok(Some(repair))
    }

    /// The signed position the ciphertext is bound to, distinct from replay order.
    pub fn file_source(&self) -> Result<Self, String> {
        Ok(self.repair()?.map_or_else(|| self.clone(), |r| r.source))
    }

    /// Every repair targets the same original file edit, including repairs
    /// of a lost replacement. None identifies a pre-sync original.
    pub fn repair_target(&self) -> Result<Option<Self>, String> {
        Ok(match self.repair()? {
            Some(r) => r.target,
            None if self.seq != 0 => Some(Self::new(
                self.time_ms,
                self.signer.clone(),
                self.stream.clone(),
                self.seq,
            )),
            None => None,
        })
    }

    /// Keep file-only metadata off unrelated winner and creator rows.
    #[must_use]
    pub fn without_repair_source(&self) -> Self {
        let mut ordinary = self.clone();
        ordinary.extra.remove(SOURCE);
        ordinary
    }

    /// Keep the original slot's order and bind only its file bytes to the repair.
    pub fn with_repair_source(&self, source: &Self, target: Option<&Self>) -> Result<Self, String> {
        if !valid(source)
            || target.is_some_and(|t| {
                !valid(t)
                    || t.signer == source.signer && t.stream == source.stream && t.seq == source.seq
            })
        {
            return Err(INVALID.to_owned());
        }
        let mut stamp = self.clone();
        let value = serde_json::to_value(Repair {
            source: source.clone(),
            target: target.cloned(),
        })
        .map_err(|_| INVALID)?;
        stamp.extra.insert(SOURCE.to_owned(), value);
        Ok(stamp)
    }
}
