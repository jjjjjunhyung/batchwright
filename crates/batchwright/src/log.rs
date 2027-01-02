//! How the crate speaks to `tracing` (R32). Everything goes through here, and has the same target. By itself `tracing` takes the path of the
//! module for that, and then a filter of somebody else would find nothing any more once code has moved to another file.

pub(crate) use tracing::field::display;
pub(crate) use tracing::{Instrument, Level, Span};

/// The target of every event and every span.
pub(crate) const TARGET: &str = "batchwright";

macro_rules! debug {
    ($($said:tt)+) => { ::tracing::debug!(target: $crate::log::TARGET, $($said)+) };
}

macro_rules! info {
    ($($said:tt)+) => { ::tracing::info!(target: $crate::log::TARGET, $($said)+) };
}

// `warn` is the name of an attribute as well, and a `use` of this module could mean either.
macro_rules! warning {
    ($($said:tt)+) => { ::tracing::warn!(target: $crate::log::TARGET, $($said)+) };
}

/// On this level a span is also there for a program that only hears of warnings.
macro_rules! error_span {
    ($($said:tt)+) => { ::tracing::error_span!(target: $crate::log::TARGET, $($said)+) };
}

/// Whether somebody wants to hear of events on this level.
macro_rules! enabled {
    ($level:expr) => {
        ::tracing::enabled!(target: $crate::log::TARGET, $level)
    };
}

pub(crate) use {debug, enabled, error_span, info, warning as warn};

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    /// Every file below this folder.
    fn files(folder: &Path) -> Vec<PathBuf> {
        let all = fs::read_dir(folder).expect("it is a folder");
        let all = all.map(|entry| entry.expect("it can be read").path());
        all.flat_map(|path| match path.is_dir() {
            true => files(&path),
            false => vec![path],
        })
        .collect()
    }

    /// Nobody meets all events in a test, such as those about a server that behaves in a strange way. So this looks at the code: whoever uses
    /// `tracing` in another file could leave out the target.
    #[test]
    fn r32_nothing_is_said_without_the_target() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let (mut looked_at, this) = (0, source.join("log.rs"));
        for path in files(&source) {
            let is_code = path.extension().is_some_and(|extension| extension == "rs");
            if !is_code || path == this {
                continue;
            }
            looked_at += 1;
            let text = fs::read_to_string(&path).expect("it is a text");
            let lines = text
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"));
            let names = |line: &&str| line.contains("tracing::");
            assert_eq!(lines.clone().find(names), None, "{}", path.display());
        }
        assert!(looked_at > 50, "{looked_at}");
    }
}
