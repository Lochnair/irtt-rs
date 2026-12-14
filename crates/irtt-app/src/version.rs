pub(crate) fn app() -> String {
    format!("irtt-rs {}\n", env!("CARGO_PKG_VERSION"))
}

#[cfg(any(feature = "client", feature = "tui"))]
pub(crate) fn client() -> String {
    #[cfg(feature = "stats")]
    let stats = format!("  stats:  {}\n", irtt_stats::VERSION);
    #[cfg(not(feature = "stats"))]
    let stats = "  stats: disabled\n";
    format!(
        "  client: {}\n{}  proto:  {}\n",
        irtt_client::VERSION,
        stats,
        irtt_proto::VERSION,
    )
}

#[cfg(feature = "server")]
pub(crate) fn server() -> String {
    format!(
        "  server: {}\n  proto:  {}\n",
        irtt_server::VERSION,
        irtt_proto::VERSION,
    )
}
