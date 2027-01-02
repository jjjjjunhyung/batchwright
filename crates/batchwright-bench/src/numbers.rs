//! What many measurements say together.

use serde::Serialize;
use std::fmt;

/// The middle one of some numbers, and between which two the middle half of them lies.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Spread {
    pub median: f64,
    pub from: f64,
    pub to: f64,
}

impl Spread {
    /// There has to be one number at least.
    pub fn of(numbers: impl IntoIterator<Item = f64>) -> Self {
        let mut numbers: Vec<_> = numbers.into_iter().collect();
        numbers.sort_by(f64::total_cmp);
        Spread {
            median: at(&numbers, 0.5),
            from: at(&numbers, 0.25),
            to: at(&numbers, 0.75),
        }
    }
}

/// The number below which this share of them lies. Between two of them it is as much of each as it is near to them.
fn at(sorted: &[f64], share: f64) -> f64 {
    let place = (sorted.len() - 1) as f64 * share;
    let (below, above) = (
        sorted[place.floor() as usize],
        sorted[place.ceil() as usize],
    );
    below + (above - below) * place.fract()
}

impl fmt::Display for Spread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Spread { median, from, to } = self;
        write!(f, "{median:.2} ({from:.2} to {to:.2})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_middle_half_of_some_numbers() {
        let spread = |numbers: &[f64]| {
            let Spread { median, from, to } = Spread::of(numbers.iter().copied());
            (median, from, to)
        };
        assert_eq!(spread(&[3.0]), (3.0, 3.0, 3.0));
        assert_eq!(spread(&[5.0, 1.0, 2.0, 4.0, 3.0]), (3.0, 2.0, 4.0));
        assert_eq!(spread(&[4.0, 1.0, 3.0, 2.0]), (2.5, 1.75, 3.25));
        // One that took very long changes nothing.
        assert_eq!(spread(&[1.0, 2.0, 3.0, 4.0, 500.0]), (3.0, 2.0, 4.0));
    }
}
