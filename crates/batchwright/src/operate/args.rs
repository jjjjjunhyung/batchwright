//! What an operator has asked for.

use super::lines::words;
use crate::store::RunQuery;
use std::fmt;
use std::time::Duration;

/// The commands, each with its options and what they do.
const COMMANDS: [(&str, &[(&str, &str)]); 11] = [
    (
        "runs",
        &[
            (
                "runs [job]",
                "the last runs: how each one stands, and why it has failed",
            ),
            ("  --open", "only those that are open"),
            (
                "  --idle 1h",
                "only open ones on which nobody has worked for so long",
            ),
            (
                "  --unclean",
                "only completed ones in which something was left out",
            ),
            ("  --limit 20", "so many at most, 100 unless set"),
            ("  --json", ""),
        ],
    ),
    (
        "show",
        &[
            (
                "show <job> [key]",
                "one run: which step has failed and why, what was set aside, and",
            ),
            (
                "",
                "what to do. Without a key the run of this job that began last",
            ),
            ("  --starts 20", "so many of its starts, 5 unless set"),
            ("  --json", ""),
        ],
    ),
    (
        "rejects",
        &[
            (
                "rejects <job> <key>",
                "the items that were set aside, and why",
            ),
            ("  --skip 100", "without the first ones"),
            ("  --limit 20", "so many at most"),
            ("  --json", ""),
        ],
    ),
    (
        "check",
        &[
            (
                "check",
                "for an alarm: ends with 2 if one of these is so, and says where",
            ),
            (
                "  --late <job>=26h",
                "no run of this job was completed for so long. Once for each job",
            ),
            (
                "  --idle 1h",
                "a run is open, and nobody has worked on it for so long",
            ),
            ("  --unclean", "something was left out in a completed run"),
            (
                "  --since 7d",
                "with --unclean: not in one that was completed before that",
            ),
            ("  --json", ""),
        ],
    ),
    (
        "stop",
        &[(
            "stop <job> <key>",
            "asks the processes that work on a run to end after their chunk",
        )],
    ),
    (
        "unblock",
        &[
            (
                "unblock <job> <key>",
                "lets a run go on that was given up, because its processes vanished",
            ),
            ("", "or too many of its starts came to nothing"),
        ],
    ),
    (
        "abandon",
        &[
            (
                "abandon <job> <key>",
                "gives an open run up, and every later start of it is refused",
            ),
            ("  --yes", "without this it only says what it would do"),
        ],
    ),
    (
        "again",
        &[
            (
                "again <job> <key>",
                "begins a run anew that is completed or was given up",
            ),
            ("  --yes", "without this it only says what it would do"),
        ],
    ),
    (
        "drop-step",
        &[
            (
                "drop-step <job> <key> <step>",
                "ends a step that the program does not have any more",
            ),
            ("  --yes", "without this it only says what it would do"),
        ],
    ),
    (
        "delete",
        &[
            (
                "delete 90d",
                "deletes the runs that ended longer ago than that",
            ),
            ("  --yes", "without this it only says what it would do"),
        ],
    ),
    (
        "prepare",
        &[(
            "prepare",
            "makes the tables, or adds what is missing in them",
        )],
    ),
];

const END: &str = "
A time is a number with s, m, h or d. With --json there is one JSON object in each line.
Nothing behind -- is an option, for a job or a key that begins with a dash.

Ends with 0, with 1 if it could not be done, with 64 if the arguments are wrong, and check with 2
if something is not well.
";

fn in_columns(rows: &[(&str, &str)]) -> String {
    let lines = rows.iter().map(|(name, what)| format!("{name:30}{what}"));
    lines
        .map(|line| line.trim_end().to_owned() + "\n")
        .collect()
}

/// What there is to ask for.
pub(super) fn usage() -> String {
    let commands = COMMANDS.map(|(_, rows)| in_columns(rows)).concat();
    format!("Looks at the runs of jobs, and changes them.\n\n{commands}{END}")
}

/// The same for somebody who has asked for something in a wrong way.
pub(super) fn usage_of(command: &str) -> String {
    match COMMANDS.iter().find(|(name, _)| *name == command) {
        Some((_, rows)) => in_columns(rows) + "\n`help` shows all commands.\n",
        None => usage(),
    }
}

/// One of the commands, with everything it needs.
#[derive(Debug, PartialEq)]
pub(super) enum Command {
    Help,
    Runs {
        query: RunQuery,
        json: bool,
    },
    Show {
        job: String,
        key: Option<String>,
        starts: u32,
        json: bool,
    },
    Rejects {
        run: Key,
        skip: u64,
        limit: Option<u64>,
        json: bool,
    },
    Check {
        late: Vec<(String, Duration)>,
        idle: Option<Duration>,
        unclean: bool,
        since: Option<Duration>,
        json: bool,
    },
    Stop(Key),
    Unblock(Key),
    Abandon {
        run: Key,
        yes: bool,
    },
    Again {
        run: Key,
        yes: bool,
    },
    DropStep {
        run: Key,
        step: String,
        yes: bool,
    },
    Delete {
        age: Duration,
        yes: bool,
    },
    Prepare,
}

/// Which run a command is about.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Key {
    pub job: String,
    pub key: String,
}

/// As somebody has to write it behind a command.
impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&words(&self.job, &self.key))
    }
}

/// The arguments, taken apart.
struct Args {
    command: String,
    /// Those that are no options.
    words: std::vec::IntoIter<String>,
    /// The options that are there, without the dashes.
    options: Vec<(String, Option<String>)>,
}

/// These have a value behind them.
const WITH_VALUE: [&str; 6] = ["idle", "late", "limit", "since", "skip", "starts"];

impl Args {
    fn new(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let (mut words, mut options) = (vec![], vec![]);
        let mut args = args.into_iter().peekable();
        while let Some(arg) = args.next() {
            if arg == "--" {
                words.extend(args.by_ref());
                break;
            }
            let Some(option) = arg.strip_prefix("--") else {
                match &*arg {
                    "-h" => options.push(("help".into(), None)),
                    _ => words.push(arg),
                }
                continue;
            };
            let (name, mut value) = match option.split_once('=') {
                Some((name, value)) => (name.to_owned(), Some(value.to_owned())),
                None => (option.to_owned(), None),
            };
            if WITH_VALUE.contains(&&*name) && value.is_none() {
                value = args.next_if(|next| !next.starts_with("--"));
                if value.is_none() {
                    return Err(format!("`--{name}` needs a value"));
                }
            }
            let can_come_again = name == "late";
            if !can_come_again && options.iter().any(|(other, _)| *other == name) {
                return Err(format!("`--{name}` is there twice"));
            }
            options.push((name, value));
        }
        let mut words = words.into_iter();
        Ok(Args {
            command: words.next().unwrap_or_default(),
            words,
            options,
        })
    }

    /// The next word, which has to be there.
    fn word(&mut self, what: &str) -> Result<String, String> {
        let missing = || format!("`{}` needs the {what}", self.command);
        self.words.next().ok_or_else(missing)
    }

    fn key(&mut self) -> Result<Key, String> {
        let job = self.word("name of a job")?;
        let key = self.word("key of a run")?;
        Ok(Key { job, key })
    }

    fn take(&mut self, name: &str) -> Option<Option<String>> {
        let at = self.options.iter().position(|(other, _)| other == name)?;
        Some(self.options.remove(at).1)
    }

    fn flag(&mut self, name: &str) -> Result<bool, String> {
        match self.take(name) {
            None => Ok(false),
            Some(None) => Ok(true),
            Some(Some(_)) => Err(format!("`--{name}` has no value")),
        }
    }

    fn value(&mut self, name: &str) -> Option<String> {
        self.take(name).flatten()
    }

    fn time(&mut self, name: &str) -> Result<Option<Duration>, String> {
        self.value(name).map(|text| time(&text)).transpose()
    }

    fn number<T: std::str::FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        let number = self.value(name).map(|text| {
            let wrong =
                |_| format!("`--{name} {text}`: that is no number, or one that is too large");
            text.parse().map_err(wrong)
        });
        number.transpose()
    }

    /// Nothing may be left that the command does not know.
    fn end(mut self) -> Result<(), String> {
        let command = match &*self.command {
            "" => "it".into(),
            command => format!("`{command}`"),
        };
        if let Some(word) = self.words.next() {
            return Err(format!("{command} needs no `{word}`"));
        }
        match self.options.pop() {
            Some((option, _)) => Err(format!("{command} has no option `--{option}`")),
            None => Ok(()),
        }
    }
}

/// `90s`, `30m`, `26h` or `7d`
fn time(text: &str) -> Result<Duration, String> {
    let wrong = || format!("`{text}` is no time. Say for example `90s`, `30m`, `26h` or `7d`");
    let unit = text.chars().next_back().ok_or_else(wrong)?;
    let seconds = match unit {
        's' => 1,
        'm' => 60,
        'h' => 60 * 60,
        'd' => 24 * 60 * 60,
        _ => return Err(wrong()),
    };
    let digits = &text[..text.len() - unit.len_utf8()];
    // `parse` also takes a plus.
    if digits.is_empty() || !digits.bytes().all(|digit| digit.is_ascii_digit()) {
        return Err(wrong());
    }
    let count: Option<u64> = digits.parse().ok();
    let time = count.and_then(|count| count.checked_mul(seconds));
    time.map(Duration::from_secs).ok_or_else(wrong)
}

/// A time in the way that somebody can write it.
pub(super) fn short(time: Duration) -> String {
    let seconds = time.as_secs();
    let units = [(24 * 60 * 60, 'd'), (60 * 60, 'h'), (60, 'm')];
    let unit = units
        .iter()
        .find(|(unit, _)| seconds > 0 && seconds % unit == 0);
    let (unit, name) = unit.unwrap_or(&(1, 's'));
    format!("{}{name}", seconds / unit)
}

/// Finds out what somebody wants. The error says what is wrong with it.
pub(super) fn parse(args: &[String]) -> Result<Command, String> {
    let mut args = Args::new(args.iter().cloned())?;
    if args.flag("help")? || args.command == "help" {
        return Ok(Command::Help);
    }
    let all = &mut args;
    let command = match &*all.command.clone() {
        "runs" => {
            let mut query = RunQuery::new();
            if let Some(job) = all.words.next() {
                query = query.job(job);
            }
            if all.flag("open")? {
                query = query.open();
            }
            if let Some(time) = all.time("idle")? {
                query = query.idle(time);
            }
            if all.flag("unclean")? {
                query = query.unclean();
            }
            if let Some(limit) = all.number("limit")? {
                query = query.limit(limit);
            }
            Command::Runs {
                query,
                json: all.flag("json")?,
            }
        }
        "show" => Command::Show {
            job: all.word("name of a job")?,
            key: all.words.next(),
            starts: all.number("starts")?.unwrap_or(5),
            json: all.flag("json")?,
        },
        "rejects" => Command::Rejects {
            run: all.key()?,
            skip: all.number("skip")?.unwrap_or(0),
            limit: all.number("limit")?,
            json: all.flag("json")?,
        },
        "check" => {
            let mut late = vec![];
            while let Some(one) = all.value("late") {
                let wrong = || {
                    format!(
                        "`--late {one}`: say the job and the time, as in `--late import-orders=26h`"
                    )
                };
                let (job, most) = one.rsplit_once('=').ok_or_else(wrong)?;
                late.push((job.to_owned(), time(most)?));
            }
            let idle = all.time("idle")?;
            let unclean = all.flag("unclean")?;
            let since = all.time("since")?;
            if late.is_empty() && idle.is_none() && !unclean {
                return Err("`check` has to know what to look for: `--late <job>=26h`, `--idle 1h` or `--unclean`".into());
            }
            if since.is_some() && !unclean {
                return Err("`--since` only says something together with `--unclean`".into());
            }
            Command::Check {
                late,
                idle,
                unclean,
                since,
                json: all.flag("json")?,
            }
        }
        "stop" => Command::Stop(all.key()?),
        "unblock" => Command::Unblock(all.key()?),
        "abandon" => Command::Abandon {
            run: all.key()?,
            yes: all.flag("yes")?,
        },
        "again" => Command::Again {
            run: all.key()?,
            yes: all.flag("yes")?,
        },
        "drop-step" => Command::DropStep {
            run: all.key()?,
            step: all.word("name of a step")?,
            yes: all.flag("yes")?,
        },
        "delete" => Command::Delete {
            age: time(&all.word("time since the end of a run, such as `90d`")?)?,
            yes: all.flag("yes")?,
        },
        "prepare" => Command::Prepare,
        "" => return Err("say what to do".into()),
        other => return Err(format!("there is no command `{other}`")),
    };
    args.end()?;
    Ok(command)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    fn parsed(args: &str) -> Result<Command, String> {
        let args: Vec<_> = args.split_whitespace().map(Into::into).collect();
        parse(&args)
    }

    /// Each command is explained, with all of its options and no others, and everything fits into a terminal.
    #[test]
    fn every_command_says_how_to_call_it() {
        let options = [
            "--open",
            "--idle 1h",
            "--unclean",
            "--limit 20",
            "--json",
            "--starts 20",
            "--skip 100",
            "--late j=26h",
            "--since 7d",
            "--yes",
        ];
        for (command, rows) in COMMANDS {
            let usage = in_columns(rows);
            let words = match command {
                "runs" | "show" => "j",
                "check" => "--unclean",
                "delete" => "90d",
                "drop-step" => "j k s",
                "prepare" => "",
                _ => "j k",
            };
            for option in options {
                let name = option.split(' ').next().unwrap_or_default();
                let is_known = match parsed(&format!("{command} {words} {option}")) {
                    Err(said) => !said.contains("has no option"),
                    Ok(_) => true,
                };
                let is_explained = usage.contains(&format!("\n  {name}"));
                assert_eq!(is_known, is_explained, "{command} {option}");
            }
            let of_it = usage_of(command);
            assert!(of_it.starts_with(&usage) && of_it.len() < usage.len() + 50);
            assert!(super::usage().contains(&usage));
        }
        assert_eq!(usage_of("nothing"), usage());
        for line in usage().lines() {
            assert!(line.chars().count() <= 100, "{line}");
        }
        for text in ["0s", "90s", "90m", "26h", "7d"] {
            assert_eq!(short(time(text).expect("it is a time")), text);
        }
        assert_eq!(short(HOUR * 48), "2d");
    }

    #[test]
    fn every_option_is_followed() {
        let run = || Key {
            job: "j".into(),
            key: "k".into(),
        };
        let (query, json, yes) = (RunQuery::new, true, true);
        let wants = [
            ("help", Command::Help),
            ("runs -h", Command::Help),
            ("show --help", Command::Help),
            (
                "runs",
                Command::Runs {
                    query: query(),
                    json: false,
                },
            ),
            (
                "runs j --open --idle 2h --unclean --limit 7 --json",
                Command::Runs {
                    query: query().job("j").open().idle(2 * HOUR).unclean().limit(7),
                    json,
                },
            ),
            (
                "show j",
                Command::Show {
                    job: "j".into(),
                    key: None,
                    starts: 5,
                    json: false,
                },
            ),
            (
                "show --starts=9 j --json k",
                Command::Show {
                    job: "j".into(),
                    key: Some("k".into()),
                    starts: 9,
                    json,
                },
            ),
            (
                "rejects j k",
                Command::Rejects {
                    run: run(),
                    skip: 0,
                    limit: None,
                    json: false,
                },
            ),
            (
                "rejects j k --skip 3 --limit 4 --json",
                Command::Rejects {
                    run: run(),
                    skip: 3,
                    limit: Some(4),
                    json,
                },
            ),
            (
                "check --late a=b=26h --late=c=90s --idle=0s --unclean --since 7d",
                Command::Check {
                    late: vec![("a=b".into(), 26 * HOUR), ("c".into(), HOUR / 40)],
                    idle: Some(Duration::ZERO),
                    unclean: true,
                    since: Some(7 * 24 * HOUR),
                    json: false,
                },
            ),
            ("stop j k", Command::Stop(run())),
            ("unblock j k", Command::Unblock(run())),
            (
                "abandon j k",
                Command::Abandon {
                    run: run(),
                    yes: false,
                },
            ),
            ("abandon --yes j k", Command::Abandon { run: run(), yes }),
            ("again j k --yes", Command::Again { run: run(), yes }),
            (
                "drop-step j k s --yes",
                Command::DropStep {
                    run: run(),
                    step: "s".into(),
                    yes,
                },
            ),
            ("delete 30m --yes", Command::Delete { age: HOUR / 2, yes }),
            ("prepare", Command::Prepare),
            ("stop -- j k", Command::Stop(run())),
        ];
        for (args, command) in wants {
            assert_eq!(parsed(args), Ok(command), "{args}");
        }
        let dashes = Key {
            job: "--json".into(),
            key: "-h".into(),
        };
        assert_eq!(parsed("stop -- --json -h"), Ok(Command::Stop(dashes)));
    }

    /// Nothing is passed over, and the error names it.
    #[test]
    fn what_cannot_be_followed_is_refused() {
        let wrong = [
            ("", "say what to do"),
            ("run", "no command `run`"),
            ("--json", "say what to do"),
            ("runs a b", "needs no `b`"),
            ("runs --yes", "`runs` has no option `--yes`"),
            ("runs --opne", "no option `--opne`"),
            ("runs --open=1", "`--open` has no value"),
            ("runs --open --open", "`--open` is there twice"),
            ("runs --idle", "`--idle` needs a value"),
            ("runs --idle --open", "`--idle` needs a value"),
            ("runs --idle 90", "`90` is no time"),
            ("runs --idle h", "`h` is no time"),
            ("runs --idle +1h", "`+1h` is no time"),
            ("runs --idle 1\u{d55c}", "is no time"),
            ("runs --idle 99999999999999999d", "is no time"),
            ("runs --limit many", "`--limit many`"),
            ("runs --limit -1", "`--limit -1`"),
            ("show", "`show` needs the name of a job"),
            ("show j k l", "needs no `l`"),
            ("stop j", "`stop` needs the key of a run"),
            ("stop j k --json", "no option `--json`"),
            ("drop-step j k", "needs the name of a step"),
            ("delete", "needs the time since the end of a run"),
            ("delete 90", "`90` is no time"),
            ("check", "has to know what to look for"),
            ("check --since 1d", "has to know what to look for"),
            ("check --idle 1h --since 1d", "only says something together"),
            ("check --late job", "say the job and the time"),
            ("check --late job=1", "`1` is no time"),
            ("check x --unclean", "needs no `x`"),
        ];
        for (args, what) in wrong {
            let said = parsed(args).expect_err(args);
            assert!(said.contains(what), "{args}: {said}");
        }
    }
}
