use std::{
    env::{self, VarError},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    str::FromStr,
    time::Duration,
};

use bpaf::{Bpaf, OptionParser};

use crate::cli::cli_enum;
use irtt_server::{ServerConfig, TimestampAllowance};

/// The ordinary IRTT port, used to build the zero-argument default binds.
const DEFAULT_PORT: u16 = 2112;

const AFTER_HELP: &str = "With no --bind, the server listens on the wildcard IRTT port for both address families ([::]:2112 and 0.0.0.0:2112) where the platform supports wildcard reply-source selection.\nRepeat --bind to serve multiple addresses in one process; any explicit --bind replaces the default pair entirely. All listeners use the same policy but keep independent session namespaces.";

// Every policy option is optional. An omitted option leaves the corresponding
// `ServerConfig` default in place, so library and CLI defaults cannot drift apart.
/// Minimal IRTT-compatible UDP server.
#[derive(Clone, Bpaf)]
#[bpaf(options, private)]
pub struct ServerArgs {
    /// Local UDP address to bind, as ADDR:PORT, for example 127.0.0.1:2112 or [::1]:2112. Host names are not resolved.
    ///
    /// Repeat the option to serve several addresses from one process, in the order given. Every listener applies the same policy options, but each keeps its own sessions and tokens, so a session belongs to the address it was opened on. Binding is all or nothing: if any address cannot be bound, none are served.
    ///
    /// With no --bind at all, the server binds the wildcard IRTT port on both address families, [::]:2112 then 0.0.0.0:2112, on platforms with wildcard reply-source support; elsewhere it fails and asks for an explicit address instead of guessing one. Any explicit --bind replaces that default pair rather than adding to it.
    ///
    /// A wildcard bind such as 0.0.0.0:2112 answers each request from the address it was sent to, using per-packet destination metadata. That is supported on Linux, macOS and FreeBSD; on other systems a wildcard bind is refused and an explicit interface address is required.
    ///
    /// A port of 0 selects an unused port per listener, so two such binds get two different ports.
    ///
    /// IRTT_SERVER_BIND sets the same thing for deployments that configure by environment (systemd, Docker, ...), and takes exactly one address, the same as one --bind. Leave it unset on ordinary hosts: the wildcard default above is already what you want there. A --bind on the command line overrides it entirely.
    #[bpaf(argument("ADDR"))]
    pub bind: Vec<SocketAddr>,

    // Decode during configuration preparation so parse errors cannot quote rejected keys.
    /// HMAC key: literal UTF-8 or lowercase 0x followed by hexadecimal bytes (digits may use either case). Empty keys and invalid hex are rejected.
    ///
    /// Authentication is global: with a key configured, every request must carry a valid MAC and every reply is authenticated. Without one, authenticated requests are dropped. The key is visible in the process arguments, or in the environment as IRTT_SERVER_HMAC.
    #[bpaf(argument("KEY"))]
    pub hmac: Option<String>,

    /// Maximum number of simultaneously live sessions across all binds (default 1024). Once the shared budget is full, opens that would create a session are silently dropped. Zero refuses every session-creating open. No-test opens remain available.
    #[bpaf(env("IRTT_SERVER_MAX_SESSIONS"), argument("COUNT"))]
    pub max_sessions: Option<usize>,

    /// Maximum live sessions per source prefix across all binds (default 64). Source UDP ports are ignored. Zero disables the source cap. The total session cap still applies.
    #[bpaf(env("IRTT_SERVER_MAX_SESSIONS_PER_SOURCE"), argument("COUNT"))]
    pub max_sessions_per_source: Option<usize>,

    /// IPv4 source prefix length, 0 to 32 (default 32).
    #[bpaf(
        long,
        env("IRTT_SERVER_SOURCE_IPV4_PREFIX"),
        argument::<PrefixLength<32>>("BITS"),
        map(|value| value.0),
        optional
    )]
    pub source_ipv4_prefix: Option<u8>,

    /// IPv6 source prefix length, 0 to 128 (default 64).
    #[bpaf(
        long,
        env("IRTT_SERVER_SOURCE_IPV6_PREFIX"),
        argument::<PrefixLength<128>>("BITS"),
        map(|value| value.0),
        optional
    )]
    pub source_ipv6_prefix: Option<u8>,

    /// Maximum echo datagram size a session may negotiate, in bytes. A longer requested length is reduced during negotiation, an open whose mandatory field block would not fit is refused, and inbound echo requests are admitted against the same limit. This is a resource bound, not an MTU.
    #[bpaf(env("IRTT_SERVER_MAX_PACKET_LENGTH"), argument("BYTES"))]
    pub max_packet_length: Option<usize>,

    /// Floor on the send interval a session may negotiate. The negotiated interval is still capped at a quarter of the idle timeout afterwards, so a value above that cap is not what actually gets negotiated.
    ///
    /// A session's reply allowance refills at the shorter of this floor and the interval it actually negotiated. Ordinarily that is this floor itself; it is the shorter, negotiated value only where the idle-timeout cap above pulled the negotiated interval below it. Use 0 for no time-based throttling.
    #[bpaf(
        long,
        env("IRTT_SERVER_MIN_INTERVAL"),
        argument::<ServerDuration<true>>("DURATION"),
        map(|value| value.0),
        optional
    )]
    pub min_interval: Option<Duration>,

    /// Echo replies one session may have answered before its allowance has to refill. Use 0 for no allowance at all, which rate-limits every echo request whatever the interval is.
    #[bpaf(env("IRTT_SERVER_BURST"), argument("COUNT"))]
    pub burst: Option<u32>,

    /// Release a session after this long without a served or rate-limited echo request. The deadline runs from the open, and release is silent. Use 0 to expire a session at the next evaluation; it is not a way to disable expiry.
    #[bpaf(
        long,
        env("IRTT_SERVER_IDLE_TIMEOUT"),
        argument::<ServerDuration<true>>("DURATION"),
        map(|value| value.0),
        optional
    )]
    pub idle_timeout: Option<Duration>,

    /// Maximum test duration a session may negotiate. A longer request is reduced to it, and a continuous request is answered with it. Omit this flag for no maximum; a maximum of zero cannot be expressed, because a negotiated duration of zero means continuous.
    #[bpaf(
        long,
        env("IRTT_SERVER_MAX_DURATION"),
        argument::<ServerDuration<false>>("DURATION"),
        map(|value| value.0),
        optional
    )]
    pub max_duration: Option<Duration>,

    /// How many timestamps this server will provide.
    ///
    /// dual: honor a request for send, receive, both or midpoint timestamps.
    /// single: provide at most one timestamp instant; a request for both is negotiated to midpoint.
    /// none: provide no timestamps at all.
    ///
    /// The requested clock source is never changed, only which instants are reported, so a single instant is still reported once per requested clock. Omit this flag to honor every requested placement.
    #[bpaf(env("IRTT_SERVER_TIMESTAMP_ALLOWANCE"), argument("MODE"))]
    pub timestamp_allowance: Option<TimestampAllowanceArg>,

    /// Refuse to provide requested traffic-class marking. Any requested DSCP is negotiated to zero, so the client is told its echo replies will be unmarked, and they are sent unmarked. The session is not refused.
    ///
    /// IRTT_SERVER_NO_DSCP sets the same thing from the environment: 0, false, f, no, n, off and an empty value leave marking enabled, and any other value disables it.
    pub no_dscp: bool,
}

impl std::fmt::Debug for ServerArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerArgs")
            .field("hmac", &self.hmac.as_ref().map(|_| "[REDACTED]"))
            .field("bind", &self.bind)
            .field("max_sessions", &self.max_sessions)
            .field("max_sessions_per_source", &self.max_sessions_per_source)
            .field("source_ipv4_prefix", &self.source_ipv4_prefix)
            .field("source_ipv6_prefix", &self.source_ipv6_prefix)
            .field("max_packet_length", &self.max_packet_length)
            .field("min_interval", &self.min_interval)
            .field("burst", &self.burst)
            .field("idle_timeout", &self.idle_timeout)
            .field("max_duration", &self.max_duration)
            .field("timestamp_allowance", &self.timestamp_allowance)
            .field("no_dscp", &self.no_dscp)
            .finish()
    }
}

cli_enum! {
    pub enum TimestampAllowanceArg {
        /// Honor every requested timestamp placement.
        Dual = "dual",
        /// Provide at most one timestamp instant; both becomes midpoint.
        Single = "single",
        /// Provide no timestamps.
        None = "none",
    }
}

impl From<TimestampAllowanceArg> for TimestampAllowance {
    fn from(value: TimestampAllowanceArg) -> Self {
        match value {
            TimestampAllowanceArg::Dual => Self::Dual,
            TimestampAllowanceArg::Single => Self::Single,
            TimestampAllowanceArg::None => Self::None,
        }
    }
}

pub(crate) fn options() -> OptionParser<ServerArgs> {
    server_args()
        .usage("Usage: irtt-server [OPTIONS]")
        .footer(AFTER_HELP)
}

impl ServerArgs {
    pub(crate) fn apply_env(&mut self) -> Result<(), String> {
        // bpaf tries an env fallback again after consuming repeatable CLI binds.
        // Any explicit bind list replaces the environment value entirely.
        if self.bind.is_empty() {
            self.bind
                .extend(env_value("IRTT_SERVER_BIND", str::parse::<SocketAddr>)?);
        }

        // bpaf can echo non-UTF-8 environment values in a parse error.
        if self.hmac.is_none() {
            self.hmac = env_value("IRTT_SERVER_HMAC", str::parse)?;
        }

        // bpaf's environment-backed switch tests presence, including for "0".
        if !self.no_dscp {
            self.no_dscp = env_value("IRTT_SERVER_NO_DSCP", |value| {
                Ok::<_, std::convert::Infallible>(!matches!(
                    value.to_ascii_lowercase().as_str(),
                    "" | "0" | "false" | "f" | "no" | "n" | "off"
                ))
            })?
            .unwrap_or(false);
        }
        Ok(())
    }

    /// The addresses this invocation binds: the requested `--bind` list, or
    /// the wildcard IRTT port on both address families if none was given.
    #[must_use]
    pub fn resolve_binds(&self) -> Vec<SocketAddr> {
        if self.bind.is_empty() {
            vec![
                SocketAddr::from((Ipv6Addr::UNSPECIFIED, DEFAULT_PORT)),
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, DEFAULT_PORT)),
            ]
        } else {
            self.bind.clone()
        }
    }

    /// Builds the server configuration this invocation asks for.
    pub fn server_config(&self) -> Result<ServerConfig, String> {
        let mut config = ServerConfig::default();
        if let Some(key) = self.hmac.as_ref() {
            config = config.with_hmac_key(crate::shared::decode_hmac_key(key)?);
        }
        if let Some(value) = self.max_sessions {
            config = config.with_max_sessions(value);
        }
        if let Some(value) = self.max_sessions_per_source {
            config = config.with_max_sessions_per_source(value);
        }
        let (ipv4, ipv6) = config.source_prefix_lengths();
        config = config
            .with_source_prefix_lengths(
                self.source_ipv4_prefix.unwrap_or(ipv4),
                self.source_ipv6_prefix.unwrap_or(ipv6),
            )
            .map_err(|error| error.to_string())?;
        if let Some(value) = self.max_packet_length {
            config = config.with_max_packet_length(value);
        }
        if let Some(value) = self.min_interval {
            config = config.with_min_send_interval(value);
        }
        if let Some(value) = self.burst {
            config = config.with_burst_allowance(value);
        }
        if let Some(value) = self.idle_timeout {
            config = config.with_idle_timeout(value);
        }
        if let Some(value) = self.max_duration {
            config = config.with_max_test_duration(value);
        }
        if let Some(value) = self.timestamp_allowance {
            config = config.with_timestamp_allowance(value.into());
        }
        // A negative capability flag, so absence is the ordinary enabled state
        // and the library default is what an unset flag leaves in place.
        if self.no_dscp {
            config = config.with_dscp_allowed(false);
        }
        Ok(config)
    }
}

fn env_value<T, E: std::fmt::Display>(
    name: &str,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> Result<Option<T>, String> {
    match env::var(name) {
        Ok(value) => parse(&value)
            .map(Some)
            .map_err(|error| format!("invalid {name}: {error}")),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8")),
    }
}

// Typed argument parsers let bpaf report the source of an invalid value.
struct PrefixLength<const MAX: u8>(u8);

impl<const MAX: u8> FromStr for PrefixLength<MAX> {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let bits = value.parse::<u8>().map_err(|error| error.to_string())?;
        if bits > MAX {
            return Err(format!("expected a prefix length from 0 to {MAX}"));
        }
        Ok(Self(bits))
    }
}

struct ServerDuration<const ALLOW_ZERO: bool>(Duration);

impl<const ALLOW_ZERO: bool> FromStr for ServerDuration<ALLOW_ZERO> {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let duration = if input == "0" {
            Duration::ZERO
        } else {
            parse_duration_units(input)?
        };
        if !ALLOW_ZERO && duration.is_zero() {
            return Err(
                "duration must be greater than zero; omit the option for no maximum".to_owned(),
            );
        }
        Ok(Self(duration))
    }
}

fn parse_duration_units(input: &str) -> Result<Duration, String> {
    let split = input
        .find(|ch: char| !ch.is_ascii_digit())
        .ok_or_else(|| "duration must include a unit: ms, s, or m".to_owned())?;
    let (number, unit) = input.split_at(split);
    if number.is_empty() {
        return Err("duration must include a value and a unit: ms, s, or m".to_owned());
    }
    let value: u64 = number
        .parse()
        .map_err(|_| format!("invalid duration value {input:?}"))?;
    match unit {
        "ms" => Ok(Duration::from_millis(value)),
        "s" => Ok(Duration::from_secs(value)),
        "m" => value
            .checked_mul(60)
            .map(Duration::from_secs)
            .ok_or_else(|| "duration is too large".to_owned()),
        _ => Err(format!(
            "unsupported duration unit {unit:?}; use ms, s, or m"
        )),
    }
}
