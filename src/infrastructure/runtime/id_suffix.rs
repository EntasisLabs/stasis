/// Numeric suffix of an allocated id such as `job-12` or `evt-job-1-4`.
/// Values that do not end in `-{digits}` are ignored so a raised floor never
/// treats `job-1:execution:0` as id 0.
pub(crate) fn trailing_counter(value: &str) -> Option<u64> {
    let (_, tail) = value.rsplit_once('-')?;
    if tail.is_empty() || !tail.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    tail.parse().ok()
}
