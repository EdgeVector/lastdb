use lastdb_app_client::{API_VERSION, Client, Key, Read, Write, Written};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect("sdkcompat")?;
    if std::env::args().nth(1).as_deref() == Some("--version") {
        client.require_api_version(API_VERSION)?;
        return Ok(());
    }
    let schema = "sdkcompat/Item";
    let key = Key::hash("rust");
    let record = json!({"body": "synthetic Rust SDK record"});
    let Written::Applied { revisions } =
        client.write(&[Write::create(schema, key.clone(), record.clone())], None)?
    else {
        return Err("the Rust SDK write did not commit".into());
    };
    assert_eq!(revisions.len(), 1);
    let mut replies = client.read(&[Read::key(schema, key.clone())])?;
    let reply = replies.remove(0).into_records()?;
    assert_eq!(reply.records.len(), 1);
    assert_eq!(reply.records[0].key, key);
    assert_eq!(reply.records[0].record, record);
    assert_eq!(reply.records[0].revision, revisions[0]);
    Ok(())
}
