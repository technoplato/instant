//! Counts that are kept apart by a name.
//!
//! What went over the wire is counted by the question that brought it
//! ([`crate::traffic`]). Whoever reads such counts keeps them, so there is an
//! end to how many names there are.

use std::collections::BTreeMap;

/// How many names are kept apart. What comes after counts as `other`.
pub(crate) const NAMES: usize = 512;

/// What is counted under `name`.
pub(crate) fn under<'c, T: Default>(counts: &'c mut BTreeMap<String, T>, name: &str) -> &'c mut T {
    let is_kept = counts.len() < NAMES || counts.contains_key(name);
    counts.entry(if is_kept { name } else { "other" }.to_owned()).or_default()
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
}
