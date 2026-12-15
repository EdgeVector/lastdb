//! Check the install receipt against its sample vectors (`vectors/receipt.json`). The
//! Contract documents job of `ci-required` runs this with the path of the file.
//!
//! Each sample is a receipt object and what a reader of this build must make of it:
//!
//! - `read`: it reads, and `expect` holds members the read value must have. With
//!   `round_trip`, writing the read value gives the sample's object again (the writer's shape).
//! - `too_new`: a version above this build's, refused as [`portable_formats::TooNew`].
//! - `invalid`: refused as not valid.

#![allow(
    clippy::disallowed_methods,
    reason = "a program reads its arguments and its file; the library of the crate does not"
)]

use portable_formats::install_receipt::{InstallReceipt, ReceiptError};
use serde_json::Value;

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: portable-receipt-vectors <vectors/receipt.json>");
    let text = std::fs::read_to_string(&path).expect("the vectors file reads");
    let document: Value = serde_json::from_str(&text).expect("the vectors file is JSON");
    let samples = document["receipts"]
        .as_array()
        .expect("the vectors have a list `receipts`");
    let mut checked = 0usize;
    for sample in samples {
        let name = sample["name"].as_str().expect("a sample has a name");
        let object = &sample["receipt"];
        let bytes = serde_json::to_vec(object).expect("a sample encodes");
        let read = InstallReceipt::from_json(&bytes);
        match sample["result"].as_str().expect("a sample has a result") {
            "read" => {
                let receipt = read.unwrap_or_else(|error| panic!("{name}: {error}"));
                let written = serde_json::to_value(&receipt).expect("a receipt encodes");
                if let Some(expect) = sample["expect"].as_object() {
                    for (member, value) in expect {
                        assert_eq!(&written[member], value, "{name}: member `{member}`");
                    }
                }
                if sample["round_trip"].as_bool() == Some(true) {
                    assert_eq!(&written, object, "{name}: the writer's shape changed");
                }
            }
            "too_new" => assert!(
                matches!(read, Err(ReceiptError::TooNew(_))),
                "{name}: a newer version was not refused as too new"
            ),
            "invalid" => assert!(
                matches!(read, Err(ReceiptError::Invalid)),
                "{name}: an invalid receipt was not refused"
            ),
            other => panic!("{name}: unknown result `{other}`"),
        }
        checked += 1;
    }
    assert!(checked >= 3, "the vectors hold fewer than 3 receipts");
    println!("install receipt vectors passed: {checked} receipts");
}
