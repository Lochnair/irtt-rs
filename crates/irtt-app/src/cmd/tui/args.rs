use std::time::Duration;

use bpaf::{Bpaf, OptionParser, Parser};

use crate::shared::client::{
    args::{checked_common_args, duration_or_default},
    parse_target, parse_test_duration, prepare_managed_run, CommonClientArgs, GroupPacingArg,
    ManagedRunSetup, TargetArg, TargetSelection,
};

pub const DEFAULT_TUI_DURATION: Duration = Duration::ZERO;

#[derive(Bpaf)]
struct TuiOptions {
    /// Managed group pacing for multi-target mode.
    ///
    /// staggered spaces active targets across the probe interval. burst sends one probe to every active target back-to-back once per interval.
    ///
    /// Values: staggered, burst (default: staggered).
    #[bpaf(argument("PACING"), fallback(GroupPacingArg::Staggered))]
    pacing: GroupPacingArg,

    /// Test duration (e.g. 2.5s, 1m30s, 500us, 100ns, 1h); use --continuous for continuous mode (0 is also accepted). The TUI defaults to continuous mode.
    #[bpaf(short('d'), long, argument::<String>("DURATION"), parse(|s| parse_test_duration(&s)), optional)]
    duration: Option<Duration>,

    /// Run continuously until interrupted (equivalent to --duration 0).
    continuous: bool,

    #[bpaf(external(checked_common_args))]
    common: CommonClientArgs,

    /// Server address/host, optionally prefixed with LABEL= and suffixed with @hmac=KEY. Repeat for multi-target mode. Keys use literal UTF-8 or lowercase 0x followed by hexadecimal bytes.
    ///
    /// Explicit labels are used in the legend and status table. A target without @hmac= inherits --hmac; @hmac= disables it for that target.
    ///
    /// Examples:
    ///   irtt-tui host.example
    ///   irtt-tui eu=host.example
    ///   irtt-tui eu=host-a.example@hmac=secret us=host-b.example
    #[bpaf(positional::<String>("TARGET"), parse(|s| parse_target(&s)), some("at least one target is required"))]
    targets: Vec<TargetArg>,
}

#[derive(Debug, Clone)]
pub struct TuiArgs {
    pub targets: Vec<TargetArg>,
    pub pacing: GroupPacingArg,
    pub duration: Duration,
    pub continuous: bool,
    pub common: CommonClientArgs,
}

pub(crate) fn options() -> OptionParser<TuiArgs> {
    tui_options()
        .parse(TuiOptions::into_args)
        .to_options()
        .descr("Minimal IRTT-compatible TUI client")
        .usage("Usage: irtt-tui [OPTIONS] <TARGET>...")
}

impl TuiOptions {
    fn into_args(self) -> Result<TuiArgs, &'static str> {
        Ok(TuiArgs {
            targets: self.targets,
            pacing: self.pacing,
            duration: duration_or_default(self.duration, self.continuous, DEFAULT_TUI_DURATION)?,
            continuous: self.continuous,
            common: self.common,
        })
    }
}

impl TuiArgs {
    /// Validate the selected targets and prepare the managed run.
    ///
    /// The TUI always requires a target: the parser rejects an empty target
    /// list, and this rejects a target set that cannot be labelled uniquely.
    pub async fn prepare(&self) -> Result<ManagedRunSetup, String> {
        prepare_managed_run(
            &self.common,
            if self.continuous {
                Duration::ZERO
            } else {
                self.duration
            },
            TargetSelection {
                targets: &self.targets,
                pacing: self.pacing,
                stdin_controlled: false,
            },
        )
        .await
    }

    pub fn is_continuous(&self) -> bool {
        self.continuous || self.duration == Duration::ZERO
    }
}

impl std::ops::Deref for TuiArgs {
    type Target = CommonClientArgs;

    fn deref(&self) -> &Self::Target {
        &self.common
    }
}
