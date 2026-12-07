use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use super::super::endpoints::gen;

const URL_FIELDS: [&str; 5] = [
    "exemem_api",
    "registry_index",
    "registry_api",
    "node_index",
    "mailbox_origin",
];

fn prod_url(field: &str) -> &'static str {
    match field {
        "exemem_api" => gen::PROD_EXEMEM_API,
        "registry_index" => gen::PROD_REGISTRY_INDEX,
        "registry_api" => gen::PROD_REGISTRY_API,
        "node_index" => gen::PROD_NODE_INDEX,
        "mailbox_origin" => gen::PROD_MAILBOX_ORIGIN,
        _ => unreachable!("url field"),
    }
}

fn json_field(field: &str, value: &str) -> String {
    serde_json::json!({ field: value }).to_string()
}

fn parsed_rejection(raw: &str) -> Result<String, &'static str> {
    match super::parse_dev_endpoints(raw) {
        super::ParsedDev::Rejected(reason) => Ok(reason),
        super::ParsedDev::Absent => Err("absent"),
        super::ParsedDev::Ready(_) => Err("accepted"),
    }
}

fn assert_hidden(reason: &str, hidden: &[&str]) {
    for value in hidden {
        assert!(!value.is_empty(), "test hidden value was empty");
        assert!(
            !reason.contains(value),
            "rejection reason included the configured value"
        );
    }
}

fn assert_reason(raw: &str, expected: &str, hidden: &[&str]) {
    let reason = parsed_rejection(raw).expect("rejection");
    assert_eq!(reason, expected);
    assert_hidden(&reason, hidden);
}

fn config_rejection(source: super::ConfigSource) -> Result<String, &'static str> {
    match source {
        super::ConfigSource::Rejected(reason) => Ok(reason),
        super::ConfigSource::Absent => Err("absent"),
        super::ConfigSource::Text(_) => Err("text"),
    }
}

#[test]
fn each_url_field_reports_not_https_without_the_value() {
    for field in URL_FIELDS {
        let value = format!("http://sentinel-not-https-{field}.example/path");
        assert_reason(
            &json_field(field, &value),
            &format!("{field} not_https"),
            &[&value],
        );
    }
}

#[test]
fn uppercase_scheme_stays_not_https() {
    let value = "HTTPS://sentinel-scheme-9f3a.example";
    assert_reason(
        &json_field("exemem_api", value),
        "exemem_api not_https",
        &[value],
    );
}

#[test]
fn http_prod_host_is_not_https_before_equals_prod_url() {
    let value = gen::PROD_MAILBOX_ORIGIN.replacen("https://", "http://", 1);
    assert_reason(
        &json_field("mailbox_origin", &value),
        "mailbox_origin not_https",
        &[&value],
    );
}

#[test]
fn each_url_field_reports_missing_host_without_the_value() {
    for field in URL_FIELDS {
        let value = format!("https:///sentinel-missing-host-{field}");
        assert_reason(
            &json_field(field, &value),
            &format!("{field} missing_host"),
            &[&value],
        );
    }
    assert_reason(
        &json_field("node_index", "https://"),
        "node_index missing_host",
        &["https://"],
    );
}

#[test]
fn each_url_field_reports_equals_prod_url_without_the_value() {
    for field in URL_FIELDS {
        let value = prod_url(field);
        assert!(value.starts_with("https://"), "compiled prod url");
        assert_reason(
            &json_field(field, value),
            &format!("{field} equals_prod_url"),
            &[value],
        );
    }
}

#[test]
fn url_under_a_prod_url_is_equals_prod_url_without_the_suffix() {
    let value = format!("{}/sentinel-under-9f3a", gen::PROD_REGISTRY_INDEX);
    assert_reason(
        &json_field("registry_index", &value),
        "registry_index equals_prod_url",
        &[&value, "sentinel-under-9f3a"],
    );
}

#[test]
fn uppercase_prod_host_is_equals_prod_url_without_the_host() {
    let rest = gen::PROD_MAILBOX_ORIGIN.trim_start_matches("https://");
    let value = format!("https://{}", rest.to_ascii_uppercase());
    assert_reason(
        &json_field("mailbox_origin", &value),
        "mailbox_origin equals_prod_url",
        &[&value, rest],
    );
}

#[test]
fn host_that_only_starts_with_a_prod_host_is_accepted() {
    let value = format!(
        "{}.sentinel-lookalike-9f3a",
        gen::PROD_MAILBOX_ORIGIN.trim_end_matches('/')
    );
    assert_eq!(
        parsed_rejection(&json_field("mailbox_origin", &value)),
        Err("accepted")
    );
}

#[test]
fn registry_list_key_reports_equals_prod_key_without_the_key() {
    let key = gen::PROD_REGISTRY_LIST_KEY;
    assert_reason(
        &json_field("registry_list_key", key),
        "registry_list_key equals_prod_key",
        &[key],
    );
}

#[test]
fn node_release_key_index_is_named_without_the_key() {
    let key = gen::PROD_NODE_RELEASE_KEYS[0];
    let raw = serde_json::json!({ "node_release_keys": [key] }).to_string();
    assert_reason(&raw, "node_release_keys[0] equals_prod_key", &[key]);
    let raw = serde_json::json!({
        "node_release_keys": ["sentinel-dev-only-key", format!("  {key}")]
    })
    .to_string();
    assert_reason(
        &raw,
        "node_release_keys[1] equals_prod_key",
        &[key, "sentinel-dev-only-key"],
    );
}

#[test]
fn registry_list_key_is_reported_before_a_release_key() {
    let list = gen::PROD_REGISTRY_LIST_KEY;
    let release = gen::PROD_NODE_RELEASE_KEYS[0];
    let raw = serde_json::json!({
        "registry_list_key": list,
        "node_release_keys": [release],
    })
    .to_string();
    assert_reason(&raw, "registry_list_key equals_prod_key", &[list, release]);
}

#[test]
fn first_bad_url_field_wins() {
    let first = "http://sentinel-first-9f3a.example";
    let second = "http://sentinel-second-9f3a.example";
    let raw = serde_json::json!({
        "exemem_api": first,
        "mailbox_origin": second,
    })
    .to_string();
    assert_reason(&raw, "exemem_api not_https", &[first, second]);
}

#[test]
fn structural_rejections_omit_the_document() {
    assert_reason("{sentinel-broken", "invalid_json", &["sentinel-broken"]);
    assert_reason(
        r#"["sentinel-array-9f3a"]"#,
        "not_an_object",
        &["sentinel-array-9f3a"],
    );
    let raw = serde_json::json!({
        "mailbox_origin": {"nested": "sentinel-type-9f3a"}
    })
    .to_string();
    assert_reason(&raw, "invalid_field_types", &["sentinel-type-9f3a"]);
    assert_reason("null", "not_an_object", &["null"]);
}

#[test]
fn absent_sections_are_not_rejections_and_a_dev_url_is_accepted() {
    assert_eq!(
        parsed_rejection(r#"{"environments":{"dev":null}}"#),
        Err("absent")
    );
    let raw = serde_json::json!({
        "environments": {"prod": {"exemem_api": "https://sentinel-other-env-9f3a.example"}}
    })
    .to_string();
    assert_eq!(parsed_rejection(&raw), Err("absent"));
    let raw = serde_json::json!({
        "environments": {"dev": {"registry_api": "http://sentinel-env-dev-9f3a.example"}}
    })
    .to_string();
    assert_reason(
        &raw,
        "registry_api not_https",
        &["http://sentinel-env-dev-9f3a.example"],
    );
    assert_eq!(
        parsed_rejection(r#"{"exemem_api":"https://dev.example.test"}"#),
        Err("accepted")
    );
}

#[test]
fn json_env_utf8_and_empty_values_name_only_the_rule() {
    use std::os::unix::ffi::OsStringExt;
    let mut bytes = b"sentinel-json-utf8-9f3a".to_vec();
    bytes.insert(0, 0xff);
    let source = super::source_from_json_var(Err(std::env::VarError::NotUnicode(
        std::ffi::OsString::from_vec(bytes),
    )))
    .expect("classified");
    let reason = config_rejection(source).expect("rejection");
    assert_eq!(reason, "LASTDB_DEV_ENVIRONMENTS_JSON invalid_utf8");
    assert_hidden(&reason, &["sentinel-json-utf8-9f3a"]);
    let source = super::source_from_json_var(Ok(" \n".to_owned())).expect("classified");
    assert_eq!(config_rejection(source), Err("absent"));
    assert!(super::source_from_json_var(Err(std::env::VarError::NotPresent)).is_none());
}

#[test]
fn unresolved_file_reason_omits_the_path() {
    let sentinel = "sentinel-unresolved-9f3a";
    let error = format!("Cannot expand ~ in path \"/tmp/{sentinel}/dev.json\"");
    let reason = super::unresolved_file_reason(&error);
    assert_eq!(reason, "LASTDB_DEV_ENVIRONMENTS_FILE unresolved");
    assert_hidden(&reason, &[sentinel, &error]);
    assert!(matches!(
        super::locate_explicit_file(OsStr::new("")),
        super::LocatedFile::Absent
    ));
}

struct RemoveDir(PathBuf);

impl Drop for RemoveDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch_dir() -> RemoveDir {
    let path = std::env::temp_dir().join(format!(
        "lastdb-dev-reject-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).expect("temp dir");
    RemoveDir(path)
}

fn write_mode(path: &Path, bytes: &[u8], mode: u32) {
    std::fs::write(path, bytes).expect("write");
    let mut perms = std::fs::metadata(path).expect("metadata").permissions();
    perms.set_mode(mode);
    std::fs::set_permissions(path, perms).expect("mode");
}

#[test]
fn file_mode_utf8_and_missing_file_name_only_the_rule() {
    let scratch = scratch_dir();
    let path_sentinel = "sentinel-path-9f3a";
    let dir = scratch.0.join(path_sentinel);
    std::fs::create_dir_all(&dir).expect("dir");

    let private = dir.join("dev.json");
    let body = br#"{"exemem_api":"http://sentinel-file-body-9f3a.example"}"#;
    write_mode(&private, body, 0o600);
    let text = match super::read_config_file(&private) {
        super::ConfigSource::Text(text) => text,
        super::ConfigSource::Rejected(_) => panic!("private file was rejected"),
        super::ConfigSource::Absent => panic!("private file was absent"),
    };
    assert_reason(
        &text,
        "exemem_api not_https",
        &["sentinel-file-body-9f3a", path_sentinel],
    );

    let loose = dir.join("loose.json");
    write_mode(&loose, b"sentinel-mode-body-9f3a", 0o644);
    let reason = config_rejection(super::read_config_file(&loose)).expect("rejection");
    assert_eq!(reason, "dev_endpoints_file unreadable_or_not_mode_0600");
    assert_hidden(&reason, &["sentinel-mode-body-9f3a", path_sentinel]);

    let bad = dir.join("bad.json");
    let mut bytes = b"sentinel-utf8-9f3a".to_vec();
    bytes.push(0xff);
    write_mode(&bad, &bytes, 0o600);
    let reason = config_rejection(super::read_config_file(&bad)).expect("rejection");
    assert_eq!(reason, "dev_endpoints_file invalid_utf8");
    assert_hidden(&reason, &["sentinel-utf8-9f3a", path_sentinel]);

    let nested = dir.join("not-a-file");
    std::fs::create_dir(&nested).expect("nested");
    let reason = config_rejection(super::read_config_file(&nested)).expect("rejection");
    assert_eq!(reason, "dev_endpoints_file unreadable_or_not_mode_0600");
    assert_hidden(&reason, &[path_sentinel]);

    assert_eq!(
        config_rejection(super::read_config_file(&dir.join("missing.json"))),
        Err("absent")
    );
}

#[test]
fn user_facing_messages_append_the_reason_only_when_dev_was_rejected() {
    let upgraded = super::attach_dev_rejection(
        true,
        "this build pins no node release key",
        Some("node_release_keys[0] equals_prod_key"),
    );
    assert_eq!(
        upgraded,
        "this build pins no node release key; runtime DEV config was rejected: node_release_keys[0] equals_prod_key"
    );
    let configured = "Exemem API URL for dev is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json)";
    assert_eq!(
        super::attach_dev_rejection(true, configured, None),
        configured
    );
    assert_eq!(
        super::attach_dev_rejection(false, configured, Some("exemem_api equals_prod_url")),
        configured
    );
    let with_reason =
        super::attach_dev_rejection(true, configured, Some("exemem_api equals_prod_url"));
    assert_eq!(
        with_reason,
        "Exemem API URL for dev is not configured (set LASTDB_DEV_ENVIRONMENTS_JSON or ~/.config/lastdb/dev-environments.json); runtime DEV config was rejected: exemem_api equals_prod_url"
    );
    assert_hidden(&with_reason, &["https://"]);
}
