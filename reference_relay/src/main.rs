#[tokio::main]
async fn main() {
    // `reference_relay frames` reads and signs frames for the proofs and serves nothing.
    if std::env::args().nth(1).as_deref() == Some("frames") {
        match reference_relay::frame_tool() {
            Ok(answer) => println!("{answer}"),
            Err(error) => {
                eprintln!("reference_relay frames: {error}");
                std::process::exit(1);
            }
        }
        return;
    }
    if let Err(error) = reference_relay::run().await {
        eprintln!("reference_relay: {error}");
        std::process::exit(1);
    }
}
