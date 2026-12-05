use std::path::PathBuf;

use clap::Parser;
use xtrans_relay::Database;

/// Issues a bearer token for one device and stores its hash in the relay
/// database. Run it against a stopped relay or a copy of the database; the
/// running server reads the table on every request, so the token works at once.
#[derive(Parser)]
#[command(name = "xtrans-relay-token", version)]
struct Args {
    /// Path to the relay database, normally `<data-dir>/relay.db`.
    #[arg(long)]
    database: PathBuf,
    /// Device id as the relay sees it: 16 hexadecimal digits or a free-form label.
    #[arg(long)]
    device: String,
}

fn main() {
    let args = Args::parse();
    let token = xtrans_relay::TokenAuth::generate();
    let db = match Database::open(&args.database) {
        Ok(db) => db,
        Err(error) => {
            eprintln!("cannot open {}: {error}", args.database.display());
            std::process::exit(1);
        }
    };
    let hash = xtrans_relay::TokenAuth::hash(&token);
    let now = jiff::Timestamp::now().as_second();
    if let Err(error) = db.register_token(&hash, &args.device, now) {
        eprintln!("cannot register the token: {error}");
        std::process::exit(1);
    }
    println!("{token}");
}
