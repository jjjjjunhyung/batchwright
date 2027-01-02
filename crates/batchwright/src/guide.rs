//! A guide in six chapters, from the first job to the nights in production.
//!
//! 1. [The first job](first_job). From an empty folder to a job that loads a file into PostgreSQL, is killed in the middle, and goes on.
//!    What the words mean, how to see what has happened, and a test that kills the job at every moment.
//! 2. [From a table to a table](table_to_table). How to read rows so that none is missed, write a thousand of them with one statement, and
//!    share the work between several processes.
//! 3. [Sending things outside](sending). Mails, calls of other services and files, and what becomes of them if the process dies on the way.
//! 4. [Choosing the settings](settings). From what you see or want to the setting and its value.
//! 5. [Running it](running). Exit codes, signals, a CronJob, alarms, and what to do on the morning after a failure.
//! 6. [Coming from Spring Batch](from_spring_batch). The same job in Java and here, and what is different on purpose.
//!
//! Read the first chapter first, because all others use its words. After that each of them stands on its own.
//!
//! The guide is a part of the documentation only. A program that uses the crate has nothing of it. What the engine promises is in
//! [`docs/rules.md`](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md), as rules with numbers such as R12.
//!
//! # Words
//!
//! Most things have their usual names here: job, step, chunk, transaction, retry. These have others, and this is what they are called
//! elsewhere:
//!
//! | Here | Elsewhere | |
//! |---|---|---|
//! | run | job instance | the name of a job together with a key, such as `import-orders` and `2026-12-27` |
//! | start | execution, attempt | one process that works on a run, from its beginning to its end |
//! | to go on | to restart, to resume | the next start begins behind what was saved |
//! | part | partition | a piece of a step that one process works on alone |
//! | to set aside | to skip | a bad item is recorded with the reason, and the step goes on without it |
//! | in doubt | sent, but not confirmed | nobody knows whether the item has arrived |
//! | passing | transient, retryable | an error after which the same can work the next time |
//! | lease | lock with an end | how long a process counts as alive after it was last heard of |

/// Makes the page of a chapter.
///
/// The chapters link to functions that are only there with a feature, and their examples need all databases. So a build without one of
/// these features links to docs.rs instead, and does not test the examples.
macro_rules! chapter {
    ($(#[$summary:meta])* $name:ident, $text:literal) => {
        $(#[$summary])*
        #[doc = ""]
        #[cfg_attr(
            not(all(
                doctest,
                not(all(feature = "mongodb", feature = "mysql", feature = "postgres", feature = "testing"))
            )),
            doc = include_str!($text)
        )]
        #[doc = ""]
        #[cfg_attr(
            all(feature = "mongodb", feature = "mysql", feature = "postgres", feature = "testing"),
            doc = include_str!("guide/links.md")
        )]
        #[cfg_attr(
            not(all(feature = "mongodb", feature = "mysql", feature = "postgres", feature = "testing")),
            doc = include_str!("guide/links_to_docs_rs.md")
        )]
        pub mod $name {}
    };
}

chapter!(
    /// The first job: a file goes into PostgreSQL, the program is killed in the middle, and the next start goes on.
    first_job,
    "guide/first_job.md"
);

chapter!(
    /// From a table to a table: pages that miss no row, a thousand rows with one statement, and parts for several processes.
    table_to_table,
    "guide/table_to_table.md"
);

chapter!(
    /// Sending things outside: what a crash leaves in doubt, whether it goes out again, and files that are whole or not there.
    sending,
    "guide/sending.md"
);

chapter!(
    /// Choosing the settings: from what you see or want to the setting and its value, and which of them belong together.
    settings,
    "guide/settings.md"
);

chapter!(
    /// Running it: exit codes, signals, a CronJob, commands and alarms, the morning after a failure, and changing a job that is under way.
    running,
    "guide/running.md"
);

chapter!(
    /// Coming from Spring Batch: one job in Java and here, what is different on purpose, what you can forget, and how to move over.
    from_spring_batch,
    "guide/from_spring_batch.md"
);
