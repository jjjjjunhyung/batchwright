//! The program with the published version.

use batchwright_old as batchwright;

#[path = "program/mod.rs"]
pub mod program;

/// The job of which this version has done one half for the tests of the crate.
#[path = "../../batchwright/tests/run-0.1.0/job.rs"]
pub(crate) mod recorded;
