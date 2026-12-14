#![forbid(unsafe_code)]

pub mod applet;
pub mod cmd;
#[doc(hidden)]
pub mod entry;
pub mod shared;
pub mod signal;

#[cfg(any(feature = "client", feature = "tui", feature = "server"))]
mod cli;
mod version;
