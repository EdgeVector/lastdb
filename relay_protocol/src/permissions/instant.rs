//! The UTC-second precision used in owner-signed permission updates.
use chrono::{DateTime, SecondsFormat, Timelike, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Canonical UTC time, with whole-second precision and a four-digit year.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct Instant(DateTime<Utc>);

impl Instant {
    /// Parse the owner's wire representation. Equivalent offsets and fractional seconds
    /// would give the same instant several signed representations.
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        if text.len() != 20 {
            return Err("expected YYYY-MM-DDTHH:MM:SSZ");
        }
        let date = DateTime::parse_from_rfc3339(text)
            .map_err(|_| "invalid UTC deadline")?
            .to_utc();
        if date.nanosecond() != 0 || date.to_rfc3339_opts(SecondsFormat::Secs, true) != text {
            return Err("expected YYYY-MM-DDTHH:MM:SSZ");
        }
        Ok(Self(date))
    }

    /// The service compares grants with its own Unix time.
    #[must_use]
    pub fn unix_seconds(self) -> i64 {
        self.0.timestamp()
    }

    pub(super) fn extend_to(ceiling: Self, now: i64, seconds: i64) -> Option<Self> {
        let next = ceiling.unix_seconds().min(now.checked_add(seconds)?);
        DateTime::from_timestamp(next, 0).map(Self)
    }
}

impl Serialize for Instant {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_rfc3339_opts(SecondsFormat::Secs, true))
    }
}

impl<'de> Deserialize<'de> for Instant {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(de)?).map_err(serde::de::Error::custom)
    }
}

/// An absent field is optional. An explicit null must never turn a timed grant into standing access.
pub(super) fn deadline<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Instant>, D::Error> {
    Instant::deserialize(de).map(Some)
}
