pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("LAN transport failed: {0}")]
    Lan(#[from] xtrans_lan::Error),
    #[error("NAT traversal failed: {0}")]
    Nat(#[from] xtrans_public::Error),
    #[error("symmetric NAT: every probe would open a different mapping")]
    SymmetricNat,
    #[error("no path opened within the probe window")]
    Timeout,
}
