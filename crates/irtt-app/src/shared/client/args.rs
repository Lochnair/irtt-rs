use std::{fmt, net::IpAddr, net::SocketAddr, time::Duration};

use bpaf::{long, Bpaf, Parser};

use crate::cli::cli_enum;
use irtt_client::{
    TimestampMode, MAX_DSCP_CODEPOINT, MAX_SERVER_FILL_BYTES, MAX_TTL, MAX_UDP_PAYLOAD_LENGTH,
};
use irtt_proto::{Clock, ReceivedStats, StampAt};

#[derive(Clone, Bpaf)]
#[bpaf(private)]
pub struct CommonClientArgs {
    /// Use IPv4 only.
    #[bpaf(short('4'), long)]
    pub ipv4: bool,

    /// Use IPv6 only.
    #[bpaf(short('6'), long)]
    pub ipv6: bool,

    /// Probe available IPv4 and IPv6 paths separately for each hostname. Labels gain /v4 or /v6; IP literals remain single targets. Families are discovered when a target is added; reconnects resolve the original hostname again within the chosen family.
    pub dual_stack: bool,

    /// Positive probe interval (e.g. 2.5s, 1m30s, 500us, 100ns, 1h).
    ///
    /// Default: 1s.
    #[bpaf(short('i'), long, argument::<String>("DURATION"), parse(|s| parse_duration(&s)), fallback(Duration::from_secs(1)))]
    pub interval: Duration,

    #[bpaf(external(timeouts))]
    pub timeouts: Vec<Duration>,

    /// UDP payload length.
    ///
    /// Default: 0.
    #[bpaf(short('l'), long, argument::<String>("BYTES"), parse(|s| parse_length(&s)), fallback(0))]
    pub length: u32,

    // Decode during configuration preparation so parse errors cannot quote rejected keys.
    /// HMAC key: literal UTF-8 or lowercase 0x followed by hexadecimal bytes.
    pub hmac: Option<String>,

    /// Clock mode to request.
    ///
    /// Values: wall, monotonic, both (default: both).
    #[bpaf(argument("CLOCK"), fallback(ClockArg::Both))]
    pub clock: ClockArg,

    /// Timestamp mode to request.
    ///
    /// Alias: --timestamps. Values: none, send, receive, both, midpoint (default: both).
    #[bpaf(
        long("tstamp"),
        long("timestamps"),
        argument("MODE"),
        fallback(TimestampArg::Both)
    )]
    pub tstamp: TimestampArg,

    /// Local kernel RX timestamping policy.
    ///
    /// Values: auto, on, off (default: auto).
    #[bpaf(argument("MODE"), fallback(KernelTimestampArg::Auto))]
    pub kernel_rx_timestamp: KernelTimestampArg,

    /// Local kernel TX timestamping policy.
    ///
    /// Values: auto, on, off (default: auto).
    #[bpaf(argument("MODE"), fallback(KernelTimestampArg::Auto))]
    pub kernel_tx_timestamp: KernelTimestampArg,

    /// Server received-stats negotiation mode
    ///
    /// Values: none, count, window, both (default: both).
    #[bpaf(argument("STATS"), fallback(ReceivedStatsArg::Both))]
    pub stats: ReceivedStatsArg,

    /// Server payload fill string to request, up to 32 bytes.
    ///
    /// Alias: --server-fill.
    #[bpaf(long("sfill"), long("server-fill"), argument::<String>("STRING"), parse(|s| parse_server_fill(&s)), optional)]
    pub server_fill: Option<String>,

    /// DSCP codepoint to request; this is not a raw TOS or Traffic Class byte.
    ///
    /// Default: 0.
    #[bpaf(long, argument::<String>("0..=63"), parse(|s| parse_dscp(&s)), fallback(0))]
    pub dscp: u8,

    /// Local outgoing IPv4 TTL or IPv6 unicast hop limit; not negotiated.
    #[bpaf(long, argument::<String>("1..=255"), parse(|s| parse_ttl(&s)), optional)]
    pub ttl: Option<u32>,

    /// Local IP address and optional UDP port to bind. If no port is specified, the operating
    /// system selects an ephemeral port. IPv6 addresses with an explicit port must use [ADDR]:PORT syntax.
    #[bpaf(long, argument::<String>("IP[:PORT]"), parse(|s| parse_bind_addr(&s)), optional)]
    pub bind_addr: Option<SocketAddr>,

    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    /// Bind the socket to a network device
    #[bpaf(long("bind-device"), argument("DEVICE"))]
    pub bind_to_device: Option<String>,

    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    /// Set the outgoing socket firewall mark
    #[bpaf(long, argument::<String>("MARK"), parse(|s| parse_mark(&s)), optional)]
    pub mark: Option<u32>,

    #[cfg(target_os = "freebsd")]
    /// Set the socket routing table (FIB)
    #[bpaf(argument("FIB"))]
    pub fib: Option<u32>,

    /// Accept safe server restrictions during negotiation.
    pub loose: bool,
}

pub(crate) fn checked_common_args() -> impl Parser<CommonClientArgs> {
    common_client_args().guard(
        |args| u8::from(args.ipv4) + u8::from(args.ipv6) + u8::from(args.dual_stack) <= 1,
        "--ipv4, --ipv6 and --dual-stack are mutually exclusive",
    )
}

fn timeouts() -> impl Parser<Vec<Duration>> {
    long("timeouts")
        .help("Comma-separated session-opening receive timeouts, one per attempt (each at least 200ms), e.g. 1s,2s,4s,8s. Omit to use the library default retry schedule.")
        .argument::<String>("DURATIONS")
        .many()
        .parse(|values| parse_value_list(values, parse_duration))
}

pub(crate) fn parse_value_list<T, E>(
    values: Vec<String>,
    parse: impl Fn(&str) -> Result<T, E>,
) -> Result<Vec<T>, E> {
    values
        .iter()
        .flat_map(|value| value.split(','))
        .map(parse)
        .collect()
}

pub(crate) fn duration_or_default(
    duration: Option<Duration>,
    continuous: bool,
    default: Duration,
) -> Result<Duration, &'static str> {
    if duration.is_some() && continuous {
        return Err("--continuous cannot be used with --duration");
    }
    Ok(duration.unwrap_or(default))
}

#[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
fn parse_mark(input: &str) -> Result<u32, std::num::ParseIntError> {
    match input
        .strip_prefix("0x")
        .or_else(|| input.strip_prefix("0X"))
    {
        Some(hex) => u32::from_str_radix(hex, 16),
        None => input.parse(),
    }
}

impl fmt::Debug for CommonClientArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("CommonClientArgs");
        debug
            .field("ipv4", &self.ipv4)
            .field("ipv6", &self.ipv6)
            .field("dual_stack", &self.dual_stack)
            .field("interval", &self.interval)
            .field("timeouts", &self.timeouts)
            .field("length", &self.length)
            .field("hmac", &self.hmac.as_ref().map(|_| "[REDACTED]"))
            .field("clock", &self.clock)
            .field("tstamp", &self.tstamp)
            .field("kernel_rx_timestamp", &self.kernel_rx_timestamp)
            .field("kernel_tx_timestamp", &self.kernel_tx_timestamp)
            .field("stats", &self.stats)
            .field("server_fill", &self.server_fill)
            .field("dscp", &self.dscp)
            .field("ttl", &self.ttl)
            .field("bind_addr", &self.bind_addr);
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        debug
            .field("bind_to_device", &self.bind_to_device)
            .field("mark", &self.mark);
        #[cfg(target_os = "freebsd")]
        debug.field("fib", &self.fib);
        debug.field("loose", &self.loose).finish()
    }
}

cli_enum! {
    pub enum KernelTimestampArg {
        /// Try kernel timestamping and fall back to userspace on initialization failure.
        Auto = "auto",
        /// Require initialization. Individual packets may still use userspace timestamps.
        On = "on",
        /// Use userspace timestamps.
        Off = "off",
    }
}

impl From<KernelTimestampArg> for TimestampMode {
    fn from(value: KernelTimestampArg) -> Self {
        match value {
            KernelTimestampArg::Auto => Self::Auto,
            KernelTimestampArg::On => Self::On,
            KernelTimestampArg::Off => Self::Off,
        }
    }
}

cli_enum! {
    pub enum ClockArg {
        Wall = "wall",
        Monotonic = "monotonic",
        Both = "both",
    }
}

impl From<ClockArg> for Clock {
    fn from(value: ClockArg) -> Self {
        match value {
            ClockArg::Wall => Self::Wall,
            ClockArg::Monotonic => Self::Monotonic,
            ClockArg::Both => Self::Both,
        }
    }
}

cli_enum! {
    pub enum TimestampArg {
        None = "none",
        Send = "send",
        Receive = "receive",
        Both = "both",
        Midpoint = "midpoint",
    }
}

impl From<TimestampArg> for StampAt {
    fn from(value: TimestampArg) -> Self {
        match value {
            TimestampArg::None => Self::None,
            TimestampArg::Send => Self::Send,
            TimestampArg::Receive => Self::Receive,
            TimestampArg::Both => Self::Both,
            TimestampArg::Midpoint => Self::Midpoint,
        }
    }
}

cli_enum! {
    pub enum ReceivedStatsArg {
        None = "none",
        Count = "count",
        Window = "window",
        Both = "both",
    }
}

impl From<ReceivedStatsArg> for ReceivedStats {
    fn from(value: ReceivedStatsArg) -> Self {
        match value {
            ReceivedStatsArg::None => Self::None,
            ReceivedStatsArg::Count => Self::Count,
            ReceivedStatsArg::Window => Self::Window,
            ReceivedStatsArg::Both => Self::Both,
        }
    }
}

fn parse_bind_addr(input: &str) -> Result<SocketAddr, String> {
    input
        .parse::<SocketAddr>()
        .or_else(|_| input.parse::<IpAddr>().map(|ip| SocketAddr::new(ip, 0)))
        .map_err(|_| "expected an IP address, optionally with a port".to_owned())
}

pub fn parse_duration(input: &str) -> Result<Duration, String> {
    let duration = parse_test_duration(input)?;
    if duration.is_zero() {
        return Err("duration must be greater than zero".to_owned());
    }
    Ok(duration)
}

pub fn parse_test_duration(input: &str) -> Result<Duration, String> {
    let input = input.trim();
    if input == "0" {
        return Ok(Duration::ZERO);
    }
    // fundu reads a bare number as seconds; keep requiring an explicit unit.
    if input.ends_with(|ch: char| ch.is_ascii_digit()) {
        return Err("duration must end with a unit, such as ms, s, m, or h".to_owned());
    }
    let duration = duration_parser()
        .parse(input)
        .map_err(|error| error.to_string())?;
    Duration::try_from(duration).map_err(|error| error.to_string())
}

/// Parses durations the way `humantime::parse_duration`, which earlier
/// releases used, did: one or more `<value><unit>` terms such as `250ms`,
/// `1.5h`, `1m30s`, or `1 hour 30 minutes`, with humantime's unit names and its
/// 30.44-day months and 365.25-day years. Exponents, infinity, and negative
/// values are rejected.
fn duration_parser() -> fundu::CustomDurationParser<'static> {
    use fundu::{CustomDurationParserBuilder, CustomTimeUnit, Multiplier, TimeUnit::*};

    CustomDurationParserBuilder::new()
        .time_units(&[
            CustomTimeUnit::with_default(NanoSecond, &["nanos", "nsec", "ns"]),
            CustomTimeUnit::with_default(MicroSecond, &["usec", "us", "µs"]),
            CustomTimeUnit::with_default(MilliSecond, &["millis", "msec", "ms"]),
            CustomTimeUnit::with_default(Second, &["seconds", "second", "secs", "sec", "s"]),
            CustomTimeUnit::with_default(Minute, &["minutes", "minute", "min", "mins", "m"]),
            CustomTimeUnit::with_default(Hour, &["hours", "hour", "hr", "hrs", "h"]),
            CustomTimeUnit::with_default(Day, &["days", "day", "d"]),
            CustomTimeUnit::with_default(Week, &["weeks", "week", "wk", "wks", "w"]),
            CustomTimeUnit::new(
                Second,
                &["months", "month", "M"],
                Some(Multiplier(2_630_016, 0)),
            ),
            CustomTimeUnit::new(
                Second,
                &["years", "year", "yr", "yrs", "y"],
                Some(Multiplier(31_557_600, 0)),
            ),
        ])
        .allow_time_unit_delimiter()
        .disable_exponent()
        .disable_infinity()
        .parse_multiple(None)
        .build()
}

pub fn parse_length(input: &str) -> Result<u32, String> {
    let length: u32 = input
        .parse()
        .map_err(|_| format!("invalid packet length {input:?}"))?;
    if length > MAX_UDP_PAYLOAD_LENGTH {
        return Err(format!("packet length must be <= {MAX_UDP_PAYLOAD_LENGTH}"));
    }
    Ok(length)
}

pub fn parse_server_fill(input: &str) -> Result<String, String> {
    if input.is_empty() {
        return Err("server fill must not be empty".to_owned());
    }
    let len = input.len();
    if len > MAX_SERVER_FILL_BYTES {
        return Err(format!(
            "server fill must be <= {MAX_SERVER_FILL_BYTES} bytes, got {len}"
        ));
    }
    Ok(input.to_owned())
}

pub fn parse_dscp(input: &str) -> Result<u8, String> {
    let value: u8 = input
        .parse()
        .map_err(|_| format!("invalid DSCP codepoint {input:?}"))?;
    if value > MAX_DSCP_CODEPOINT {
        return Err(format!("DSCP codepoint must be <= {MAX_DSCP_CODEPOINT}"));
    }
    Ok(value)
}

pub fn parse_ttl(input: &str) -> Result<u32, String> {
    let value: u32 = input
        .parse()
        .map_err(|_| format!("invalid TTL/hop limit {input:?}"))?;
    if value == 0 || value > MAX_TTL {
        return Err(format!("TTL/hop limit must be in range 1..={MAX_TTL}"));
    }
    Ok(value)
}
