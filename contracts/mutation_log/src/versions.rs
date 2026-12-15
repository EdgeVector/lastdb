//! The two LastDB versions every signed change carries, and the table of what each label needs.
//!
//! ```text
//! version = major(2) ‖ minor(2) ‖ patch(2)      big-endian
//! header  = … ‖ time(8) ‖ needs(6) ‖ written_by(6) ‖ n(2) ‖ …
//! ```
//!
//! - `needs` is the oldest LastDB that understands the change. It is not chosen where a change
//!   is signed: it comes from the one table here, [`needs`], by the label of the change. A
//!   label, and a later addition to what a label may carry, gets one line in that table.
//! - `written_by` is the LastDB version of the build that signed. It is shown in readouts and
//!   is never a reason to accept or refuse anything.
//!
//! A reader compares `needs` with its own version ([`THIS_BUILD`]). A frame that needs a newer
//! LastDB reads exactly as a frame of a label the build does not know
//! ([`crate::FrameBody::NotUnderstood`]): the signature and the chain link are checked, the
//! bytes are kept, nothing of it is applied and its stream waits. That holds for a label the
//! build knows too, so a later change to what a label may carry needs no new label.

use std::fmt;

use crate::labels::LogLabel;

/// A LastDB version: `major.minor.patch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// The major number.
    pub major: u16,
    /// The minor number.
    pub minor: u16,
    /// The patch number.
    pub patch: u16,
}

impl Version {
    /// The length of a version in a frame.
    pub const BYTES: usize = 6;

    /// The version `major.minor.patch`.
    #[must_use]
    pub const fn new(major: u16, minor: u16, patch: u16) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }

    /// The bytes of the version in a frame: `major(2) ‖ minor(2) ‖ patch(2)`, big-endian.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; Self::BYTES] {
        let (major, minor, patch) = (
            self.major.to_be_bytes(),
            self.minor.to_be_bytes(),
            self.patch.to_be_bytes(),
        );
        [major[0], major[1], minor[0], minor[1], patch[0], patch[1]]
    }

    /// The version that `bytes` are in a frame.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; Self::BYTES]) -> Self {
        Self {
            major: u16::from_be_bytes([bytes[0], bytes[1]]),
            minor: u16::from_be_bytes([bytes[2], bytes[3]]),
            patch: u16::from_be_bytes([bytes[4], bytes[5]]),
        }
    }

    /// The base version of a version string: `1.2.3`, or the `1.2.3` before the `-` or `+` of
    /// `1.2.3-nightly.20270115.g0123456`. `None` for any other text.
    #[must_use]
    pub const fn parse(text: &str) -> Option<Self> {
        let text = text.as_bytes();
        let mut parts = [0u32; 3];
        let (mut part, mut digits, mut at) = (0, 0, 0);
        while at < text.len() {
            let byte = text[at];
            if byte.is_ascii_digit() {
                parts[part] = parts[part] * 10 + (byte - b'0') as u32;
                digits += 1;
                if parts[part] > u16::MAX as u32 {
                    return None;
                }
            } else if byte == b'.' && part < 2 && digits > 0 {
                part += 1;
                digits = 0;
            } else if (byte == b'-' || byte == b'+') && part == 2 && digits > 0 {
                break;
            } else {
                return None;
            }
            at += 1;
        }
        if part != 2 || digits == 0 {
            return None;
        }
        #[allow(
            clippy::cast_possible_truncation,
            reason = "each part was checked against u16::MAX above"
        )]
        Some(Self::new(parts[0] as u16, parts[1] as u16, parts[2] as u16))
    }

    /// True when `self` is a newer version than `other`.
    #[must_use]
    pub const fn newer_than(self, other: Self) -> bool {
        if self.major != other.major {
            return self.major > other.major;
        }
        if self.minor != other.minor {
            return self.minor > other.minor;
        }
        self.patch > other.patch
    }

    const fn newest(self, other: Self) -> Self {
        if other.newer_than(self) {
            other
        } else {
            self
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// The LastDB version in which the unified protocol first ships. Every label of the first
/// table needs it.
pub const FIRST_UNIFIED_VERSION: Version = Version::new(0, 24, 0);

/// The version of the source: the version of the workspace.
const SOURCE_VERSION: Version = match Version::parse(env!("CARGO_PKG_VERSION")) {
    Some(version) => version,
    None => panic!("the workspace version is not major.minor.patch"),
};

/// The version a release build was given: the base of its version string
/// (`FOLDDB_BUILD_VERSION_OVERRIDE`, as the node's own version string reads it). A stable
/// release carries its number there, and a nightly `<workspace version>-nightly.<date>.g<commit>`.
/// A build with no such name, or with one that is no version, is the version of the source.
/// The source version is a floor: a build never says it is older than its source.
const RELEASE_VERSION: Version = match option_env!("FOLDDB_BUILD_VERSION_OVERRIDE") {
    Some(named) => match Version::parse(named) {
        Some(version) => SOURCE_VERSION.newest(version),
        None => SOURCE_VERSION,
    },
    None => SOURCE_VERSION,
};

/// The LastDB version of this build: what it writes as `written_by`, and what it compares the
/// `needs` of a frame with.
#[cfg(not(feature = "proof-future-label"))]
pub const THIS_BUILD: Version = RELEASE_VERSION;

/// The LastDB version of this build. A proof build stands for a newer LastDB: it is one minor
/// version above the same source built without the feature.
#[cfg(feature = "proof-future-label")]
pub const THIS_BUILD: Version = Version::new(RELEASE_VERSION.major, RELEASE_VERSION.minor + 1, 0);

/// What each label needs: the oldest LastDB that understands a change of that label. This is
/// the one place a `needs` value is written. A label has the same layout for ever, so a line
/// here never changes; a later addition to what a change may carry gets its own line and its
/// own version.
const NEEDS: [(LogLabel, Version); 6] = [
    (LogLabel::Create, FIRST_UNIFIED_VERSION),
    (LogLabel::Grant, FIRST_UNIFIED_VERSION),
    (LogLabel::Data, FIRST_UNIFIED_VERSION),
    (LogLabel::Proposal, FIRST_UNIFIED_VERSION),
    (LogLabel::Heads, FIRST_UNIFIED_VERSION),
    (LogLabel::Snapshot, FIRST_UNIFIED_VERSION),
];

// A build reads what it writes: nothing in the table needs a newer LastDB than this build.
const _: () = {
    let mut at = 0;
    while at < NEEDS.len() {
        assert!(
            !NEEDS[at].1.newer_than(THIS_BUILD),
            "the needs table names a version newer than this build"
        );
        at += 1;
    }
};

/// The oldest LastDB that understands a change of `label`.
#[must_use]
pub fn needs(label: LogLabel) -> Version {
    NEEDS
        .iter()
        .find(|(known, _)| *known == label)
        .map_or(THIS_BUILD, |(_, version)| *version)
}

/// The `needs` of a change of the label `name` that this build signs. A label outside the
/// table is one only this build knows, so it needs this build.
pub(crate) fn needs_of(name: &str) -> Version {
    LogLabel::parse(name).map_or(THIS_BUILD, needs)
}

/// True when this build reads a frame that says it needs `needs`.
#[must_use]
pub fn reads(needs: Version) -> bool {
    !needs.newer_than(THIS_BUILD)
}

/// What a device saw on one stream: the highest `needs` among the changes it read there, and
/// the `written_by` of the newest of them. A device keeps it as 12 bytes,
/// `needs(6) ‖ written_by(6)`, the order of the two fields in a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeenVersions {
    /// The highest `needs` among the changes read.
    pub needs: Version,
    /// The `written_by` of the newest change read.
    pub written_by: Version,
}

impl SeenVersions {
    /// The length of the stored form.
    pub const BYTES: usize = 2 * Version::BYTES;

    /// What one change with these two versions shows.
    #[must_use]
    pub const fn of(needs: Version, written_by: Version) -> Self {
        Self { needs, written_by }
    }

    /// What is known after a later change of the same stream is read too.
    #[must_use]
    pub const fn then(self, later: Self) -> Self {
        Self {
            needs: self.needs.newest(later.needs),
            written_by: later.written_by,
        }
    }

    /// The stored form: `needs(6) ‖ written_by(6)`.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::BYTES);
        out.extend_from_slice(&self.needs.to_bytes());
        out.extend_from_slice(&self.written_by.to_bytes());
        out
    }

    /// Read the stored form. `None` for bytes of another length.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (needs, written_by) = bytes.split_first_chunk::<{ Version::BYTES }>()?;
        let written_by = <[u8; Version::BYTES]>::try_from(written_by).ok()?;
        Some(Self {
            needs: Version::from_bytes(*needs),
            written_by: Version::from_bytes(written_by),
        })
    }
}
