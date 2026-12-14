use std::ffi::OsString;

use bpaf::{Args, OptionParser, ParseFailure};

pub(crate) fn parse<T>(
    options: OptionParser<T>,
    argv: &[OsString],
    program: &str,
    report: fn() -> String,
) -> T {
    let args = argv.get(1..).unwrap_or_default();
    let version = env!("CARGO_PKG_VERSION");
    match options
        .version(version)
        .run_inner(Args::from(args).set_name(program))
    {
        Ok(value) => value,
        Err(ParseFailure::Stdout(doc, full)) => {
            // bpaf normally expands long help on a second help flag.
            let long_help = args
                .iter()
                .take_while(|arg| *arg != "--")
                .any(|arg| arg == "--help");
            let output = doc.monochrome(full || long_help);
            if output.trim_end() == format!("Version: {version}") {
                print!("{program} {version}\n{}", report());
            } else {
                println!("{output}");
            }
            std::process::exit(0);
        }
        Err(ParseFailure::Completion(output)) => {
            print!("{output}");
            std::process::exit(0);
        }
        Err(ParseFailure::Stderr(doc)) => {
            // bpaf diagnostics may quote a value or an unrecognized token.
            // Avoid formatting them when argv may contain an inline key.
            if args.iter().any(|arg| {
                let arg = arg.as_encoded_bytes();
                arg == b"--hmac"
                    || arg.starts_with(b"--hmac=")
                    || arg.windows(b"@hmac=".len()).any(|part| part == b"@hmac=")
            }) {
                exit_with_error(
                    "invalid arguments (details omitted because an HMAC key may be present)",
                );
            }
            exit_with_error(doc);
        }
    }
}

pub(crate) fn exit_with_error(error: impl std::fmt::Display) -> ! {
    eprintln!("error: {error}");
    std::process::exit(2);
}

macro_rules! cli_enum {
    ($vis:vis enum $name:ident { $($(#[$meta:meta])* $variant:ident = $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis enum $name {
            $($(#[$meta])* $variant),+
        }

        impl std::str::FromStr for $name {
            type Err = &'static str;

            fn from_str(input: &str) -> Result<Self, Self::Err> {
                match input {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(concat!("expected one of: ", $($value, ", ",)+).trim_end_matches(", ")),
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(match self {
                    $(Self::$variant => $value,)+
                })
            }
        }
    };
}

pub(crate) use cli_enum;
