//! Delta-debugging shrinker. Deletes pieces of a failing op list or schedule
//! tape until every remaining piece is required for the failure.

use std::future::Future;

/// Smallest subsequence of `items` that still fails, in the original order.
///
/// `fails` must be deterministic. The input itself has to fail; otherwise it
/// is returned unchanged.
#[cfg_attr(not(test), allow(dead_code))]
pub fn ddmin<T: Clone>(items: Vec<T>, mut fails: impl FnMut(&[T]) -> bool) -> Vec<T> {
    if items.len() < 2 || !fails(&items) {
        return items;
    }
    let mut current = items;
    let mut granularity = 2usize;
    while current.len() >= 2 {
        let chunks = split_count(current.len(), granularity);
        let mut reduced = false;
        for index in 0..chunks.len() {
            let without = concat_except(&current, &chunks, index);
            if without.len() < current.len() && fails(&without) {
                current = without;
                granularity = 2.max(granularity.saturating_sub(1));
                reduced = true;
                break;
            }
            let only = slice_chunk(&current, &chunks[index]);
            if only.len() < current.len() && fails(&only) {
                current = only;
                granularity = 2.max(granularity.saturating_sub(1));
                reduced = true;
                break;
            }
        }
        if reduced {
            continue;
        }
        if granularity >= current.len() {
            break;
        }
        granularity = (granularity.saturating_mul(2)).min(current.len());
    }
    current
}

/// Async [`ddmin`]. The plant demo re-runs the harness for each candidate.
pub async fn ddmin_async<T, F, Fut>(items: Vec<T>, mut fails: F) -> Vec<T>
where
    T: Clone,
    F: FnMut(&[T]) -> Fut,
    Fut: Future<Output = bool>,
{
    if items.len() < 2 || !fails(&items).await {
        return items;
    }
    let mut current = items;
    let mut granularity = 2usize;
    while current.len() >= 2 {
        let chunks = split_count(current.len(), granularity);
        let mut reduced = false;
        for index in 0..chunks.len() {
            let without = concat_except(&current, &chunks, index);
            if without.len() < current.len() && fails(&without).await {
                current = without;
                granularity = 2.max(granularity.saturating_sub(1));
                reduced = true;
                break;
            }
            let only = slice_chunk(&current, &chunks[index]);
            if only.len() < current.len() && fails(&only).await {
                current = only;
                granularity = 2.max(granularity.saturating_sub(1));
                reduced = true;
                break;
            }
        }
        if reduced {
            continue;
        }
        if granularity >= current.len() {
            break;
        }
        granularity = (granularity.saturating_mul(2)).min(current.len());
    }
    current
}

fn split_count(len: usize, granularity: usize) -> Vec<(usize, usize)> {
    let n = granularity.max(1).min(len.max(1));
    let mut chunks = Vec::with_capacity(n);
    let mut start = 0;
    for index in 0..n {
        let end = if index + 1 == n {
            len
        } else {
            start + (len - start) / (n - index)
        };
        if start < end {
            chunks.push((start, end));
        }
        start = end;
    }
    chunks
}

fn concat_except<T: Clone>(items: &[T], chunks: &[(usize, usize)], skip: usize) -> Vec<T> {
    let mut out = Vec::new();
    for (index, &(start, end)) in chunks.iter().enumerate() {
        if index != skip {
            out.extend(items[start..end].iter().cloned());
        }
    }
    out
}

fn slice_chunk<T: Clone>(items: &[T], chunk: &(usize, usize)) -> Vec<T> {
    items[chunk.0..chunk.1].to_vec()
}

#[cfg(test)]
mod tests {
    use super::ddmin;

    #[test]
    fn drops_pieces_that_are_not_required() {
        let shrunk = ddmin(vec![0, 1, 0, 2, 0, 3], |items| {
            items.contains(&1) && items.contains(&2)
        });
        assert_eq!(shrunk, vec![1, 2]);
    }

    #[test]
    fn keeps_the_input_when_it_does_not_fail() {
        assert_eq!(ddmin(vec![1, 2, 3], |_| false), vec![1, 2, 3]);
    }
}
