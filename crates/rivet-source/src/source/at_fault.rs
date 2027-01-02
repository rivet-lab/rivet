//! The column at fault for a failed read, found by reading fewer columns each time.

/// The first of `columns` at fault, where `fails` tells whether a read of some of them fails; none when a read of all does not, or when the column left does not fail on its own. Each read halves what is left.
pub fn first_at_fault<T>(columns: &[T], mut fails: impl FnMut(&[T]) -> bool) -> Option<&T> {
    let mut left = columns;
    let mut seen = !left.is_empty() && fails(left);
    if !seen {
        return None;
    }
    while left.len() > 1 {
        let (first, rest) = left.split_at(left.len() / 2);
        seen = fails(first);
        left = match seen {
            true => first,
            false => rest,
        };
    }
    left.first().filter(|_| seen || fails(left))
}

#[cfg(test)]
mod tests {
    use crate::source::at_fault::first_at_fault;

    /// A column is blamed only by a read of it alone, whatever the reads before it met.
    #[test]
    fn a_sound_column_is_not_blamed_when_the_reads_disagree() {
        for n in 1..40usize {
            let columns: Vec<usize> = (0..n).collect();
            for met in 1..8 {
                let mut reads = 0;
                let found = first_at_fault(&columns, |some| {
                    reads += 1;
                    reads <= met && some.contains(&0)
                });
                assert!(found.is_none_or(|c| *c == 0), "{n} {met}: {found:?}");
            }
        }
    }

    /// The first column at fault is found wherever it stands, in as many reads as halving takes, and no column is blamed for a read that works.
    #[test]
    fn the_first_column_at_fault_is_found_by_halving() {
        for n in 0..40usize {
            let columns: Vec<usize> = (0..n).collect();
            for bad in 0..=n {
                let mut reads = 0u32;
                let found = first_at_fault(&columns, |some| {
                    reads += 1;
                    some.iter().any(|c| *c == bad || *c == bad + 3)
                });
                assert_eq!(found.copied(), (bad < n).then_some(bad), "{n} {bad}");
                let most = 2 + n.next_power_of_two().ilog2();
                assert!(reads <= most, "{n} {bad}: {reads} reads");
            }
        }
    }
}
