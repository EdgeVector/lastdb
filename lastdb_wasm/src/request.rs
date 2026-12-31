//! One request of the page, and the shapes its replies share.

use serde_json::{json, Value};

/// What an op answers. `None` means the module that was asked does not have the op.
pub(crate) type Answer = Option<Result<Value, String>>;

pub(crate) struct Request(Value);

impl Request {
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes)
            .map(Self)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn optional(&self, name: &str) -> Option<String> {
        self.0[name].as_str().map(str::to_owned)
    }

    pub(crate) fn text(&self, name: &str) -> Result<String, String> {
        self.optional(name).ok_or_else(|| format!("missing {name}"))
    }

    pub(crate) fn number(&self, name: &str) -> Result<u64, String> {
        self.0[name]
            .as_u64()
            .ok_or_else(|| format!("{name} is not a number"))
    }

    pub(crate) fn number_or_zero(&self, name: &str) -> u64 {
        self.number_or(name, 0)
    }

    pub(crate) fn number_or(&self, name: &str, other: u64) -> u64 {
        self.0[name].as_u64().unwrap_or(other)
    }

    pub(crate) fn strings(&self, name: &str) -> Vec<String> {
        self.0[name].as_array().map_or_else(Vec::new, |list| {
            list.iter()
                .filter_map(|value| value.as_str().map(str::to_owned))
                .collect()
        })
    }

    /// The field as JSON text.
    pub(crate) fn json_text(&self, name: &str) -> String {
        self.0[name].to_string()
    }

    pub(crate) fn hex(&self, name: &str) -> Result<Vec<u8>, String> {
        let text = self.text(name)?;
        if text.len() % 2 != 0 || !text.is_ascii() {
            return Err("not hex".into());
        }
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).map_err(|_| "not hex".to_owned()))
            .collect()
    }
}

pub(crate) fn hex_text(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `true` for a call that succeeded and returns nothing.
pub(crate) fn done(result: Result<(), lastdb_ffi::FfiError>) -> Result<Value, String> {
    result.map(|()| json!(true)).map_err(failed)
}

pub(crate) fn value<T: Into<Value>>(
    result: Result<T, lastdb_ffi::FfiError>,
) -> Result<Value, String> {
    result.map(Into::into).map_err(failed)
}

pub(crate) fn failed(error: lastdb_ffi::FfiError) -> String {
    error.to_string()
}
