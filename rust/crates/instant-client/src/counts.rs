//! Counts that are kept apart by a name.
//!
//! What went over the wire is counted by the question that brought it
//! ([`crate::traffic`]), and what was written to the disk by the work that
//! wrote it ([`crate::persist::Written`]). Whoever reads such counts keeps
//! them, so there is an end to how many names there are.

use std::collections::BTreeMap;

/// How many names are kept apart. What comes after counts as `other`.
pub(crate) const NAMES: usize = 512;

/// What is counted under `name`.
pub(crate) fn under<'c, T: Default>(counts: &'c mut BTreeMap<String, T>, name: &str) -> &'c mut T {
    let is_kept = counts.len() < NAMES || counts.contains_key(name);
    counts.entry(if is_kept { name } else { "other" }.to_owned()).or_default()
}

/// The name of the function that `work`, a closure, is written in: what some
/// work is counted under without being told a name.
pub(crate) fn function_of<F>(_work: &F) -> &'static str {
    let mut path = std::any::type_name::<F>();
    while let Some(outer) = path.strip_suffix("::{{closure}}") {
        path = outer;
    }
    // The types that a function is made for stand after its name, and may
    // have such lists of their own.
    if path.ends_with('>') {
        let mut open = 0;
        let begins = path.rfind(|c| {
            open += match c {
                '>' => 1,
                '<' => -1,
                _ => 0,
            };
            open == 0
        });
        path = begins.map_or(path, |at| &path[..at]);
    }
    path.rsplit("::").next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_names_that_are_kept_apart_have_an_end() {
        let mut counts = BTreeMap::<String, u64>::new();
        for n in 0..NAMES + 2 {
            *under(&mut counts, &n.to_string()) += 1;
        }
        assert_eq!(counts.len(), NAMES + 1);
        assert_eq!(counts["other"], 2);
        *under(&mut counts, "7") += 1;
        assert_eq!(counts["7"], 2, "one that has a name keeps it");
    }

    struct Asks<T>(T);

    impl<T> Asks<T> {
        fn in_a_method(&self) -> &'static str {
            function_of(&|| ())
        }

        fn made_for<U: Default>(&self) -> &'static str {
            function_of(&|| U::default())
        }
    }

    impl<T> Drop for Asks<T> {
        fn drop(&mut self) {
            assert_eq!(function_of(&|| ()), "drop");
        }
    }

    /// Whatever the function is made for, and however deep in it the work is
    /// written.
    #[tokio::test]
    async fn work_is_named_by_the_function_it_is_written_in() {
        fn plain() -> &'static str {
            function_of(&|| ())
        }
        async fn waits() -> &'static str {
            (|| function_of(&|| ()))()
        }
        assert_eq!(plain(), "plain");
        assert_eq!(waits().await, "waits");
        assert_eq!(Asks(vec![1]).in_a_method(), "in_a_method");
        assert_eq!(Asks(vec![1]).made_for::<Vec<Option<String>>>(), "made_for");
    }
}
