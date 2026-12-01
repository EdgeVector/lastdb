#[tokio::main]
async fn main() {
    if let Err(error) = reference_relay::run().await {
        eprintln!("reference_relay: {error}");
        std::process::exit(1);
    }
}
