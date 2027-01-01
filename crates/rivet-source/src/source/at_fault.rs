//! The column at fault for a failed read, found by reading fewer columns each time.

/// The first of `columns` at fault, where `fails` tells whether a read of some of them fails; none when a read of all does not. Each read halves what is left.
pub fn first_at_fault<T>(columns: &[T], mut fails: impl FnMut(&[T]) -> bool) -> Option<&T> {
    if columns.is_empty() || !fails(columns) {
        return None;
    }
    let mut left = columns;
    while left.len() > 1 {
        let (first, rest) = left.split_at(left.len() / 2);
        left = match fails(first) {
            true => first,
            false => rest,
        };
    }
    left.first()
}

#[cfg(test)]
mod tests {
    use crate::source::at_fault::first_at_fault;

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
                let most = 1 + n.next_power_of_two().ilog2();
                assert!(reads <= most, "{n} {bad}: {reads} reads");
            }
        }
    }
}
