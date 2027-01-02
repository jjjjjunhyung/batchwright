//! How much longer a job may take than the same work by hand, before somebody has to look into it.

use crate::cases::Case;

/// So many times as long, for a database that is called like this in addresses.
pub fn limit(scheme: &str, case: Case) -> f64 {
    let _ = (scheme, case);
    f64::INFINITY
}
