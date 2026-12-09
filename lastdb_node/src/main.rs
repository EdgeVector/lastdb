//! `lastdbd` entry. The shipping daemon is `bin/lastdbd_main.rs`, included
//! unchanged. The `embedded` feature has no Unix socket server.

#[cfg(not(feature = "embedded"))]
include!("bin/lastdbd_main.rs");

#[cfg(feature = "embedded")]
fn main() -> std::process::ExitCode {
    let _ = std::io::Write::write_all(
        &mut std::io::stderr().lock(),
        b"lastdbd: the embedded node has no Unix socket server\n",
    );
    std::process::ExitCode::from(2)
}
