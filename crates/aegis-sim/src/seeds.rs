//! Running a test with many seeds, and one of them again.

use std::ops::Range;

use crate::trace::Tracing;

/// The environment variable that replaces the usual seeds: `42`, or a range like `1000..2000`.
const VARIABLE: &str = "AEGIS_SEEDS";

/// Runs a test with each of the usual seeds, or with those in the environment variable
/// `AEGIS_SEEDS`. If that is a single seed, its trace is printed.
///
/// If a run panics, the command that repeats it is printed. `test` is the part of that command
/// that selects the test, for example `-p aegis-sim --test chaos my_test`.
///
/// Returns whether there were at least as many seeds as usual. If not, it makes no sense to
/// check how often something happened.
///
/// # Panics
///
/// Panics if the environment variable has the wrong format.
#[expect(
    clippy::disallowed_methods,
    reason = "this chooses which runs to do, and has no influence on a run"
)]
pub fn run_seeds(test: &str, usual: Range<u64>, mut run: impl FnMut(u64, Tracing)) -> bool {
    let enough = usual.end - usual.start;
    let chosen = std::env::var(VARIABLE).ok();
    let (seeds, tracing) = chosen.map_or((usual, Tracing::Hash), |text| {
        parse(&text).unwrap_or_else(|| panic!("{VARIABLE} must be like 42 or 1000..2000"))
    });
    let count = seeds.end.saturating_sub(seeds.start);
    for seed in seeds {
        let _report = Report { test, seed };
        run(seed, tracing);
    }
    count >= enough
}

fn parse(text: &str) -> Option<(Range<u64>, Tracing)> {
    if let Some((start, end)) = text.split_once("..") {
        let range = start.parse().ok()?..end.parse().ok()?;
        (!range.is_empty()).then_some((range, Tracing::Hash))
    } else {
        let seed: u64 = text.parse().ok()?;
        Some((seed..seed.checked_add(1)?, Tracing::Print))
    }
}

/// Says how to repeat a run if it panics.
struct Report<'a> {
    test: &'a str,
    seed: u64,
}

impl Drop for Report<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("\n{}", instructions(self.test, self.seed));
        }
    }
}

fn instructions(test: &str, seed: u64) -> String {
    format!(
        "Seed {seed} failed. This command repeats the run and prints everything that happens:\n\
         {VARIABLE}={seed} cargo test {test} -- --nocapture\n"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_are_a_number_or_a_range() {
        assert_eq!(parse("42"), Some((42..43, Tracing::Print)));
        assert_eq!(parse("7..9"), Some((7..9, Tracing::Hash)));
        for wrong in ["", "x", "1..", "..2", "3..3", "4..2", "1..2..3", "-1"] {
            assert_eq!(parse(wrong), None, "{wrong:?}");
        }
    }

    #[test]
    fn a_failure_can_be_repeated_with_one_command() {
        let text = instructions("-p aegis-sim --test chaos some_test", 42);
        let command =
            "AEGIS_SEEDS=42 cargo test -p aegis-sim --test chaos some_test -- --nocapture";
        assert!(text.lines().any(|line| line == command), "{text}");
    }
}
