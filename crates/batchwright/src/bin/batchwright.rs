//! Looks at the runs of jobs in any database that the crate knows, and changes them. The commands are those of `batchwright::operate`.
//!
//! ```text
//! cargo install batchwright --features cli
//! DATABASE_URL=postgres://localhost/shop batchwright show import-orders 2026-12-27
//! ```

use batchwright::memory::Memory;
use batchwright::mongodb::Mongo;
use batchwright::mysql::Mysql;
use batchwright::operate::{asks_a_database, in_one_line, operate, operate_into, usage};
use batchwright::postgres::Pg;
use batchwright::store::Store;
use mongodb::options::ConnectionString;
use sqlx::mysql::MySqlConnectOptions;
use sqlx::postgres::PgConnectOptions;
use std::fmt::Display;
use std::io::{Write, stderr, stdout};
use std::net::IpAddr;
use std::process::ExitCode;

const OWN_USAGE: &str = "\
batchwright [--database <address>] [--schema <name>] <command>

--database <address>          postgres://user@host/name, mysql://user@host/name, which is also for
                              MariaDB, or mongodb://user@host/name. Without it the one in
                              DATABASE_URL, where nobody else sees the password
--schema <name>               the schema of PostgreSQL that has the tables, if it is another one
                              than the first of the search_path
--version

";

/// Why nothing was done.
enum Trouble {
    /// The arguments or the address are wrong.
    Wrong(String),
    /// There is no way to the database, or it refuses this user.
    Failed(String),
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = std::env::args_os().skip(1).map(|arg| arg.into_string());
    let (what, code) = match args.collect::<Result<Vec<_>, _>>() {
        Ok(args) => match run(args).await {
            Ok(code) => return code,
            Err(Trouble::Wrong(what)) => (what, 64),
            Err(Trouble::Failed(what)) => (what, 1),
        },
        Err(_) => ("the arguments are not all in UTF-8".into(), 64),
    };
    // Nobody can be told that this does not work.
    let _ = writeln!(stderr(), "{}", in_one_line(&what));
    code.into()
}

async fn run(args: Vec<String>) -> Result<ExitCode, Trouble> {
    let (own, args) = Own::new(args)?;
    if own.version {
        let _ = writeln!(stdout(), "batchwright {}", env!("CARGO_PKG_VERSION"));
        return Ok(ExitCode::SUCCESS);
    }
    if !asks_a_database(&args) {
        // Somebody who wants help, or needs it.
        let is_help = args
            .iter()
            .any(|arg| ["help", "--help", "-h"].contains(&&**arg));
        if is_help || args.is_empty() {
            let _ = write!(stdout(), "{OWN_USAGE}{}", usage());
            return Ok(if is_help { 0 } else { 64 }.into());
        }
        return Ok(operate(&Memory::new(), args).await);
    }
    let address = own.database.or_else(|| std::env::var("DATABASE_URL").ok());
    let missing = "say where the runs are, with `--database <address>` or with DATABASE_URL in the environment";
    let address = address.ok_or_else(|| Trouble::Wrong(missing.into()))?;
    at(&address, own.schema.as_deref(), args).await
}

/// The options that are not for a command.
#[derive(Default)]
struct Own {
    database: Option<String>,
    schema: Option<String>,
    version: bool,
}

impl Own {
    /// Takes them out of the arguments, wherever they are.
    fn new(args: Vec<String>) -> Result<(Self, Vec<String>), Trouble> {
        let (mut own, mut others) = (Own::default(), vec![]);
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            if arg == "--" {
                others.push(arg);
                others.extend(args);
                break;
            }
            let (name, value) = match arg.split_once('=') {
                Some((name, value)) => (name, Some(value.to_owned())),
                None => (&*arg, None),
            };
            let place = match name {
                "--database" => &mut own.database,
                "--schema" => &mut own.schema,
                "--version" | "-V" => {
                    own.version = true;
                    continue;
                }
                _ => {
                    others.push(arg);
                    continue;
                }
            };
            let missing = || Trouble::Wrong(format!("`{name}` needs a value"));
            let value = value.or_else(|| args.next()).ok_or_else(missing)?;
            if place.replace(value).is_some() {
                return Err(Trouble::Wrong(format!("`{name}` is there twice")));
            }
        }
        Ok((own, others))
    }
}

/// What the address begins with says which database it is.
async fn at(address: &str, schema: Option<&str>, args: Vec<String>) -> Result<ExitCode, Trouble> {
    let scheme = address.split_once("://").map(|(scheme, _)| scheme);
    if schema.is_some() && !matches!(scheme, Some("postgres" | "postgresql")) {
        return Err(Trouble::Wrong("only PostgreSQL has a `--schema`".into()));
    }
    let failed =
        |e: batchwright::Error| Trouble::Failed(without_password(&format!("{e:?}"), address));
    match scheme {
        Some("postgres" | "postgresql") => {
            let options = read(address, address.parse::<PgConnectOptions>())?;
            if !is_on_this_computer(address, &options) && !says_whether_tls(address) {
                return Err(wants_tls("sslmode", ["verify-full", "require", "disable"]));
            }
            let store = Pg::connect(address).await.map_err(failed)?;
            let store = match schema {
                Some(schema) => store.schema(schema),
                None => store,
            };
            Ok(operates(&store, args, address).await)
        }
        Some("mongodb" | "mongodb+srv") => {
            let parsed = read(address, ConnectionString::parse(address))?;
            let missing = "the address does not say in which database the runs are, as `mongodb://localhost/shop` does";
            let name = parsed.default_database;
            let name = name.ok_or_else(|| Trouble::Wrong(missing.into()))?;
            let store = Mongo::connect(address, &name).await.map_err(failed)?;
            Ok(operates(&store, args, address).await)
        }
        Some("mysql" | "mariadb") => {
            let options = read(address, address.parse::<MySqlConnectOptions>())?;
            let is_here = options.get_socket().is_some() || is_this_computer(options.get_host());
            if !is_here && !has_setting(address, &["sslmode", "ssl-mode"]) {
                let ways = ["VERIFY_IDENTITY", "REQUIRED", "DISABLED"];
                return Err(wants_tls("ssl-mode", ways));
            }
            let store = Mysql::connect(address).await.map_err(failed)?;
            Ok(operates(&store, args, address).await)
        }
        _ => {
            let what = "the address has to begin with `postgres://`, `mysql://`, `mariadb://` or `mongodb://`, which says what database it is";
            Err(Trouble::Wrong(what.into()))
        }
    }
}

/// Without this setting the driver goes on without TLS if the server does not have it, and says nothing.
fn wants_tls(name: &str, [checked, any, none]: [&str; 3]) -> Trouble {
    Trouble::Wrong(format!(
        "the address does not say whether the way to the server has to be encrypted. Add `?{name}={checked}` for TLS to a server with the \
         right certificate, `?{name}={any}` for TLS to any server, or `?{name}={none}`"
    ))
}

/// The same as [`operate`], but no error has the password in it.
async fn operates(store: &impl Store, args: Vec<String>, address: &str) -> ExitCode {
    let mut errors = vec![];
    let code = operate_into(store, args, &mut stdout(), &mut errors).await;
    let errors = without_password(&String::from_utf8_lossy(&errors), address);
    let _ = write!(stderr(), "{errors}");
    code.into()
}

/// The names and values behind the `?`.
fn settings(address: &str) -> impl Iterator<Item = (&str, &str)> {
    let settings = address.split_once('?').map_or("", |(_, settings)| settings);
    let settings = settings.split(['&', '#']);
    settings.map(|setting| setting.split_once('=').unwrap_or((setting, "")))
}

/// Whether nobody can listen on the way to the server.
fn is_on_this_computer(address: &str, options: &PgConnectOptions) -> bool {
    // This goes before the name of the host.
    if settings(address).any(|(name, _)| name == "hostaddr")
        || std::env::var_os("PGHOSTADDR").is_some()
    {
        return false;
    }
    let host = options.get_host();
    options.get_socket().is_some() || host.starts_with('/') || is_this_computer(host)
}

fn is_this_computer(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost" || host.parse().is_ok_and(|ip: IpAddr| ip.is_loopback())
}

fn has_setting(address: &str, names: &[&str]) -> bool {
    settings(address).any(|(name, _)| names.contains(&name))
}

fn says_whether_tls(address: &str) -> bool {
    has_setting(address, &["sslmode", "ssl-mode"]) || std::env::var_os("PGSSLMODE").is_some()
}

/// What the driver has made of the address. If it cannot read it, its error can have a piece of the password in it, because that has a
/// character that ends it too early.
fn read<T, E: Display>(address: &str, parsed: Result<T, E>) -> Result<T, Trouble> {
    let rest = address.split_once("://").map_or("", |(_, rest)| rest);
    let has_password = rest.contains('@') || !passwords(address).is_empty();
    // With `app:12/secret@host` the server would be `app`, and its port 12.
    let place = rest.split(['?', '#']).next().unwrap_or_default();
    let is_odd = place
        .split_once('/')
        .is_some_and(|(_, name)| name.contains('@'));
    match parsed {
        Ok(parsed) if !is_odd => Ok(parsed),
        Err(e) if !has_password => Err(Trouble::Wrong(format!(
            "the address of the database cannot be read: {e}"
        ))),
        _ => {
            let what = "the address of the database cannot be read. In a password every character but letters and digits has to be written \
                        with a `%`, such as `%40` for `@`";
            Err(Trouble::Wrong(what.into()))
        }
    }
}

/// The password in an address, as it is written there and as it is meant.
fn passwords(address: &str) -> Vec<String> {
    let address = address.split_once("://").map_or(address, |(_, rest)| rest);
    let user = address.rsplit_once('@').map(|(user, _)| user);
    let behind_user = user.and_then(|user| Some(user.split_once(':')?.1));
    let set = settings(address).filter(|(name, _)| *name == "password");
    let written = behind_user.into_iter().chain(set.map(|(_, value)| value));
    let written = written.filter(|password| !password.is_empty());
    written
        .flat_map(|password| [password.to_owned(), decoded(password)])
        .collect()
}

/// `%40` is `@`.
fn decoded(text: &str) -> String {
    let (mut bytes, mut left) = (vec![], text.as_bytes());
    while let Some((first, rest)) = left.split_first() {
        let code = rest.get(..2).filter(|_| *first == b'%');
        let code = code.and_then(|code| std::str::from_utf8(code).ok());
        let code = code.and_then(|code| u8::from_str_radix(code, 16).ok());
        bytes.push(code.unwrap_or(*first));
        left = &rest[if code.is_some() { 2 } else { 0 }..];
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// No driver says it in an error, as far as anybody knows. But nobody has to rely on that.
fn without_password(text: &str, address: &str) -> String {
    let passwords = passwords(address).into_iter();
    passwords.fold(text.to_owned(), |text, password| {
        text.replace(&password, "***")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(address: &str) -> PgConnectOptions {
        address.parse().expect("it can be read")
    }

    #[test]
    fn r40_an_address_of_another_computer_says_whether_it_wants_tls() {
        for here in [
            "postgres://localhost/shop",
            "postgres://app:secret@127.0.0.1:5433/shop",
            "postgres://[::1]/shop",
            "postgres://%2Frun%2Fpostgresql/shop",
            "postgres:///shop?host=/run/postgresql",
        ] {
            assert!(is_on_this_computer(here, &options(here)), "{here}");
        }
        for there in [
            "postgres://db.example.org/shop",
            "postgres://10.0.0.7/shop",
            "postgres://localhost.example.org/shop",
            "postgres://localhost/shop?hostaddr=10.0.0.7",
            "postgres://localhost/shop?host=db.example.org",
        ] {
            assert!(!is_on_this_computer(there, &options(there)), "{there}");
            assert!(!says_whether_tls(there), "{there}");
            let and = if there.contains('?') { '&' } else { '?' };
            assert!(says_whether_tls(&format!("{there}{and}sslmode=require")));
        }
        assert!(!says_whether_tls(
            "postgres://sslmode=x@db.example.org/sslmode=require"
        ));
    }

    #[test]
    fn r40_an_address_of_mysql_says_so_as_well() {
        for (host, is_here) in [
            ("localhost", true),
            ("127.0.0.1", true),
            ("[::1]", true),
            ("10.0.0.7", false),
            ("localhost.example.org", false),
        ] {
            assert_eq!(is_this_computer(host), is_here, "{host}");
        }
        let has = |address| has_setting(address, &["sslmode", "ssl-mode"]);
        assert!(has("mysql://db.example.org/shop?ssl-mode=REQUIRED"));
        assert!(!has("mysql://db.example.org/shop?ssl-ca=ssl-mode"));
    }

    #[test]
    fn r40_nobody_sees_the_password() {
        let addresses = [
            ("postgres://app:s%40fe@db/shop", "s@fe s%40fe"),
            ("mongodb://app:s:f/e@db/shop", "s:f/e"),
            (
                "postgres://app@db/shop?sslmode=require&password=s%26fe",
                "s&fe",
            ),
            ("postgres://app:one@db/shop?password=two", "one two"),
        ];
        for (address, secrets) in addresses {
            for secret in secrets.split(' ') {
                let text = without_password(&format!("the password {secret} is wrong"), address);
                assert_eq!(text, "the password *** is wrong", "{address}");
            }
        }
        for address in [
            "postgres://app@db/shop",
            "postgres://db/shop",
            "postgres://app:@db/shop",
        ] {
            assert_eq!(without_password("for app at db", address), "for app at db");
        }
        // The port is a piece of the password here, and the drivers say what they have found in its place.
        for address in [
            "postgres://app:12/secret@db/shop",
            "mongodb://app:12/secret@db/shop",
            "mongodb://app:se?cret@db/shop",
        ] {
            let read = match address.starts_with("mongodb") {
                true => read(address, ConnectionString::parse(address)).map(drop),
                false => read(address, address.parse::<PgConnectOptions>()).map(drop),
            };
            match read {
                Err(Trouble::Wrong(what)) => {
                    assert!(
                        what.contains("`%40` for `@`") && !what.contains("cret"),
                        "{what}"
                    );
                }
                _ => panic!("{address} is no address"),
            }
        }
    }
}
