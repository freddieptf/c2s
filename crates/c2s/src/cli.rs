//! The command line.

pub const USAGE: &str = "\
Keeps SQL tables up to date from CouchDB changes feeds.

Usage: c2s [OPTIONS] [CONFIG]

Arguments:
  [CONFIG]  The config file. Default: stream.yml

Options:
      --reprocess <FEED>  Read the feed again from its first change, in the
                          background, with no change to the config. The feed
                          is followed as before meanwhile, and rows that did
                          not change cost nothing downstream. Can be given
                          more than once.
  -h, --help              Print this help
  -V, --version           Print the version

Addresses and passwords are not in the config file. It names the environment
variables or files that hold them, such as CONN_STR, which is where a feed
reads its CouchDB address unless it says otherwise. A file is read again
after a failure, so a rotated password is picked up.

Config keys, joins, aggregates and how a config can change once state exists:
docs/config.md in the repository.";

#[derive(Debug, PartialEq)]
pub enum Command {
    Run {
        config: String,
        reprocess: Vec<String>,
    },
    Help,
    Version,
}

/// Reads the arguments after the program's name.
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let mut args = args.into_iter();
    let mut config = None;
    let mut reprocess = vec![];
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            "--reprocess" => reprocess.push(
                args.next()
                    .filter(|feed| !feed.starts_with('-'))
                    .ok_or("--reprocess needs a feed id")?,
            ),
            option if option.starts_with('-') => {
                return Err(format!("unknown option {option}, see --help"))
            }
            _ if config.is_some() => return Err(format!("unexpected argument {arg}, see --help")),
            _ => config = Some(arg),
        }
    }
    Ok(Command::Run {
        config: config.unwrap_or_else(|| "stream.yml".into()),
        reprocess,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> Result<Command, String> {
        parse(args.iter().map(|a| a.to_string()))
    }

    fn run(config: &str, reprocess: &[&str]) -> Result<Command, String> {
        Ok(Command::Run {
            config: config.into(),
            reprocess: reprocess.iter().map(|f| f.to_string()).collect(),
        })
    }

    #[test]
    fn no_arguments_read_stream_yml() {
        assert_eq!(parsed(&[]), run("stream.yml", &[]));
    }

    #[test]
    fn a_config_and_feeds_to_read_again() {
        assert_eq!(parsed(&["my.yml"]), run("my.yml", &[]));
        assert_eq!(
            parsed(&["--reprocess", "a", "my.yml", "--reprocess", "b"]),
            run("my.yml", &["a", "b"])
        );
    }

    #[test]
    fn help_and_version_win_wherever_they_are() {
        assert_eq!(parsed(&["--help"]), Ok(Command::Help));
        assert_eq!(parsed(&["my.yml", "-h"]), Ok(Command::Help));
        assert_eq!(parsed(&["-V"]), Ok(Command::Version));
        assert_eq!(
            parsed(&["--reprocess", "a", "--version"]),
            Ok(Command::Version)
        );
    }

    #[test]
    fn a_mistyped_option_is_not_taken_for_a_file() {
        let error = parsed(&["--reprocesss", "a"]).unwrap_err();
        assert_eq!(error, "unknown option --reprocesss, see --help");
        assert!(parsed(&["-x"]).is_err());
    }

    #[test]
    fn reprocess_needs_a_feed() {
        assert!(parsed(&["--reprocess"])
            .unwrap_err()
            .contains("needs a feed id"));
        assert!(parsed(&["--reprocess", "--help"]).is_err());
    }

    #[test]
    fn one_config_only() {
        assert!(parsed(&["a.yml", "b.yml"])
            .unwrap_err()
            .contains("unexpected argument b.yml"));
    }

    #[test]
    fn the_help_names_every_option() {
        for option in [
            "--reprocess",
            "--help",
            "--version",
            "stream.yml",
            "CONN_STR",
        ] {
            assert!(USAGE.contains(option), "{option}");
        }
    }
}
