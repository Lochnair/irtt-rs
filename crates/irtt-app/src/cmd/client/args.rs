use std::time::Duration;

use crate::shared::client::{
    args::{checked_common_args, duration_or_default, parse_value_list},
    parse_target, parse_test_duration, prepare_managed_run, CommonClientArgs, GroupPacingArg,
    ManagedRunSetup, TargetArg, TargetSelection, TimestampArg,
};
use bpaf::{Bpaf, OptionParser, Parser};

use crate::cli::cli_enum;

pub const DEFAULT_CLIENT_DURATION: Duration = Duration::from_secs(10);

#[derive(Bpaf)]
struct ClientOptions {
    /// Read one complete desired target set per stdin line in continuous mode. Commas separate targets and backslash escapes commas within a target. [] selects an empty desired set. Records are limited to 64 KiB. EOF stops the client gracefully and may discard a revision that has not yet been acknowledged as applied.
    targets_stdin: bool,

    /// Negotiate parameters with each target and exit without sending measurement probes. Duration options still set the requested duration, but do not keep this mode running. Reports negotiated parameters using the selected output format, without a measurement summary.
    #[bpaf(short('n'), long)]
    no_test: bool,

    /// Managed group pacing for multi-target mode.
    ///
    /// staggered spaces active targets across the probe interval. burst sends one probe to every active target back-to-back once per interval.
    ///
    /// Values: staggered, burst (default: staggered).
    #[bpaf(argument("PACING"), fallback(GroupPacingArg::Staggered))]
    pacing: GroupPacingArg,

    /// Test duration (e.g. 2.5s, 1m30s, 500us, 100ns, 1h); use --continuous for continuous mode (0 is also accepted).
    ///
    /// When statistics support is compiled in and --no-stats is not selected, finite runs retain exact statistics for final summaries. Continuous mode uses bounded-memory running statistics and prints a final summary when interrupted; --targets-stdin also prints the final retained summary on EOF.
    #[bpaf(short('d'), long, argument::<String>("DURATION"), parse(|s| parse_test_duration(&s)), optional)]
    duration: Option<Duration>,

    /// Run continuously until interrupted (equivalent to --duration 0).
    continuous: bool,

    /// Disable statistics collection and final summaries; retain measurement event output.
    /// Accepted even when statistics support is not compiled in.
    no_stats: bool,

    /// Retry failed initial opens and closed, failed, or silent sessions independently per target. Requires --continuous or --duration 0. Unsuccessful connections use exponential backoff (defaults: 250ms initial, 10s maximum), configurable with --reconnect-initial-delay and --reconnect-max-delay. Use --reconnect-timeout to configure silence detection and --no-stats when only measurement events are needed.
    reconnect: bool,

    /// Reconnect after this long without valid replies while sending probes.
    ///
    /// Default: 10s. Requires --reconnect.
    #[bpaf(long, argument::<String>("DURATION"), parse(|s| crate::shared::client::parse_duration(&s)), optional)]
    reconnect_timeout: Option<Duration>,

    /// Initial retry delay, restored after a valid reply.
    ///
    /// Default: 250ms. Requires --reconnect.
    #[bpaf(long, argument::<String>("DURATION"), parse(|s| crate::shared::client::parse_duration(&s)), optional)]
    reconnect_initial_delay: Option<Duration>,

    /// Maximum retry delay (must be at least twice the initial delay).
    ///
    /// Default: 10s. Requires --reconnect.
    #[bpaf(long, argument::<String>("DURATION"), parse(|s| crate::shared::client::parse_duration(&s)), optional)]
    reconnect_max_delay: Option<Duration>,

    #[bpaf(external(checked_common_args))]
    common: CommonClientArgs,

    /// Event row output format.
    ///
    /// Table is the default interactive format. CSV, TSV, and JSON Lines default to all columns for structured export.
    ///
    /// Values: table, csv, tsv, jsonl (default: table).
    #[bpaf(short('f'), long, argument("FORMAT"), fallback(OutputFormat::Table))]
    format: OutputFormat,

    /// Filter output by event type. Accepts comma-separated names or repeated options. If omitted, the normal output behavior is unchanged.
    ///
    /// Values: session_started, no_test_completed, session_closed, echo_sent, echo_reply, loss, duplicate, late, warning.
    #[bpaf(argument::<String>("EVENTS"), many, parse(parse_events))]
    events: Vec<EventKind>,

    /// Comma-separated event row columns, or default/all.
    ///
    /// The default table columns are compact and hide echo_sent rows unless explicitly selected with --events. Custom table columns include all event rows. Run --list-columns to see valid names.
    #[bpaf(short('c'), long, argument("COLUMNS"))]
    columns: Option<String>,

    /// List available event row columns and aliases, then exit.
    ///
    /// A server argument is not required when listing columns.
    list_columns: bool,

    /// Header policy for table, CSV, and TSV output.
    ///
    /// JSON Lines never prints a header.
    ///
    /// Values: auto, always, never (default: auto).
    #[bpaf(argument("HEADER"), fallback(HeaderMode::Auto))]
    header: HeaderMode,

    /// Include extra fields in table output and final summaries.
    #[bpaf(short('v'), long)]
    verbose: bool,

    /// Server address/host, optionally prefixed with LABEL= and suffixed with @hmac=KEY. Repeat for multi-target mode. Keys use literal UTF-8 or lowercase 0x followed by hexadecimal bytes.
    ///
    /// Examples:
    ///   irtt-client host-a:2112 host-b:2112
    ///   irtt-client eu=host-a:2112 us=host-b:2112
    ///   irtt-client ams=host-a:2112@hmac=secret public=host-b:2112@hmac=
    ///
    /// A target without @hmac= inherits --hmac. @hmac= explicitly disables it for that target.
    #[bpaf(positional::<String>("TARGET"), parse(|s| parse_target(&s)), many)]
    targets: Vec<TargetArg>,
}

#[derive(Debug, Clone)]
pub struct ClientArgs {
    pub targets: Vec<TargetArg>,
    pub targets_stdin: bool,
    pub no_test: bool,
    pub pacing: GroupPacingArg,
    pub duration: Duration,
    pub continuous: bool,
    pub no_stats: bool,
    pub reconnect: bool,
    pub reconnect_timeout: Duration,
    pub reconnect_initial_delay: Duration,
    pub reconnect_max_delay: Duration,
    pub common: CommonClientArgs,
    pub format: OutputFormat,
    pub events: Vec<EventKind>,
    pub columns: Option<String>,
    pub list_columns: bool,
    pub header: HeaderMode,
    pub verbose: bool,
}

pub(crate) fn options() -> OptionParser<ClientArgs> {
    client_options()
        .parse(ClientOptions::into_args)
        .to_options()
        .descr("Minimal IRTT-compatible stream client")
        .usage("Usage: irtt-client [OPTIONS] [TARGET]...")
}

impl ClientOptions {
    fn into_args(self) -> Result<ClientArgs, &'static str> {
        if self.no_test && (self.targets_stdin || self.reconnect) {
            return Err("--no-test cannot be used with --targets-stdin or --reconnect");
        }
        if !self.reconnect
            && (self.reconnect_timeout.is_some()
                || self.reconnect_initial_delay.is_some()
                || self.reconnect_max_delay.is_some())
        {
            return Err("reconnect tuning options require --reconnect");
        }
        Ok(ClientArgs {
            targets: self.targets,
            targets_stdin: self.targets_stdin,
            no_test: self.no_test,
            pacing: self.pacing,
            duration: duration_or_default(self.duration, self.continuous, DEFAULT_CLIENT_DURATION)?,
            continuous: self.continuous,
            no_stats: self.no_stats,
            reconnect: self.reconnect,
            reconnect_timeout: self.reconnect_timeout.unwrap_or(Duration::from_secs(10)),
            reconnect_initial_delay: self
                .reconnect_initial_delay
                .unwrap_or(Duration::from_millis(250)),
            reconnect_max_delay: self.reconnect_max_delay.unwrap_or(Duration::from_secs(10)),
            common: self.common,
            format: self.format,
            events: self.events,
            columns: self.columns,
            list_columns: self.list_columns,
            header: self.header,
            verbose: self.verbose,
        })
    }
}

fn parse_events(values: Vec<String>) -> Result<Vec<EventKind>, &'static str> {
    parse_value_list(values, str::parse)
}

impl ClientArgs {
    /// Validate the selected targets and prepare the managed run.
    ///
    /// Targets are only required here. `--list-columns` returns before this is
    /// called, so listing columns still needs no target.
    pub async fn prepare(&self) -> Result<ManagedRunSetup, String> {
        if self.reconnect && !self.is_continuous() {
            return Err("--reconnect requires --continuous or --duration 0".to_owned());
        }
        if self
            .reconnect_initial_delay
            .checked_mul(2)
            .is_none_or(|minimum| self.reconnect_max_delay < minimum)
        {
            return Err(
                "--reconnect-max-delay must be at least twice --reconnect-initial-delay".to_owned(),
            );
        }
        if self.targets_stdin && !self.is_continuous() {
            return Err("--targets-stdin requires --continuous or --duration 0".to_owned());
        }
        let mut setup = prepare_managed_run(
            &self.common,
            if self.continuous {
                Duration::ZERO
            } else {
                self.duration
            },
            TargetSelection {
                targets: &self.targets,
                pacing: self.pacing,
                stdin_controlled: self.targets_stdin,
            },
        )
        .await?;
        if self.no_test {
            setup.client.request.run_mode = irtt_client::RunMode::NoTest;
        }
        Ok(setup)
    }

    pub fn is_continuous(&self) -> bool {
        self.continuous || self.duration == Duration::ZERO
    }

    pub fn timestamp_mode(&self) -> TimestampArg {
        self.common.tstamp
    }
}

impl std::ops::Deref for ClientArgs {
    type Target = CommonClientArgs;

    fn deref(&self) -> &Self::Target {
        &self.common
    }
}

cli_enum! {
    pub enum EventKind {
        SessionStarted = "session_started",
        NoTestCompleted = "no_test_completed",
        SessionClosed = "session_closed",
        EchoSent = "echo_sent",
        EchoReply = "echo_reply",
        Loss = "loss",
        Duplicate = "duplicate",
        Late = "late",
        Warning = "warning",
    }
}

impl EventKind {
    pub(super) fn name(self) -> String {
        self.to_string()
    }
}

cli_enum! {
    pub enum OutputFormat {
        /// Readable terminal table output.
        Table = "table",
        /// Comma-separated event rows.
        Csv = "csv",
        /// Tab-separated event rows.
        Tsv = "tsv",
        /// One JSON object per event row.
        Jsonl = "jsonl",
    }
}

impl OutputFormat {
    pub fn prints_summary(self) -> bool {
        matches!(self, Self::Table)
    }
}

cli_enum! {
    pub enum HeaderMode {
        /// Print headers for table, CSV, and TSV output.
        Auto = "auto",
        /// Always print headers where the format supports them.
        Always = "always",
        /// Never print headers.
        Never = "never",
    }
}
