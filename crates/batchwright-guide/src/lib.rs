//! Runs the examples of the README, of the guide and of the functions on real databases.
//!
//! The doctests of `batchwright` compile these examples, and run only those that need no database. Here `build.rs` makes a module of each
//! of the others, which is called like the page and the heading above it, or like the function that it is about. The tests in the folder
//! `tests` do with them what a reader does: they make the tables of the page, call the function or start the program, kill it, and look at
//! what is there. So an example that does not work any more fails a test, and so does one whose heading was changed without the test.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

thread_local! {
    /// The address and the name of the database for the examples that this thread calls.
    static DATABASE: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
    /// The folder with their files.
    static FOLDER: RefCell<PathBuf> = const { RefCell::new(PathBuf::new()) };
}

/// From now on the examples that this thread calls work in this database.
pub fn work_in(address: &str, name: &str) {
    DATABASE.set(Some((address.into(), name.into())));
}

/// From now on they read the files in this folder.
pub fn read_in(folder: &Path) {
    FOLDER.set(folder.into());
}

/// Stands in an example in the place of the name of a file. A program finds its files in the folder in which it was started.
pub fn file(name: &str) -> String {
    FOLDER.with_borrow(|folder| folder.join(name).display().to_string())
}

/// Stands in an example in the place of its address. A program gets it from the variable `DATABASE_URL`.
pub fn address() -> String {
    let chosen = DATABASE.with_borrow(|database| database.as_ref().map(|(it, _)| it.clone()));
    chosen.unwrap_or_else(|| variable("DATABASE_URL"))
}

/// The same for the name of a database of MongoDB, and for the variable `DATABASE_NAME`.
pub fn name() -> String {
    let chosen = DATABASE.with_borrow(|database| database.as_ref().map(|(_, it)| it.clone()));
    chosen.unwrap_or_else(|| variable("DATABASE_NAME"))
}

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} does not say where the database is"))
}

/// The name of a whole program, such as `first_job::the_program`, and its function `main`.
pub type Program = (&'static str, fn() -> ExitCode);

include!(concat!(env!("OUT_DIR"), "/examples.rs"));
