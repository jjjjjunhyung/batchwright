//! Is one of the programs in the documentation. The variable `PROGRAM` says which one, such as `first_job::the_program`, because the
//! arguments are those of the program itself.

use batchwright_guide::PROGRAMS;
use std::process::ExitCode;

fn main() -> ExitCode {
    let wanted = std::env::var("PROGRAM").unwrap_or_default();
    if let Some((_, program)) = PROGRAMS.iter().find(|(name, _)| *name == wanted) {
        return program();
    }
    eprintln!("PROGRAM has to be one of these:");
    for (name, _) in PROGRAMS {
        eprintln!("  {name}");
    }
    ExitCode::from(64)
}
