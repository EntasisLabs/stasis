//! Classify provider HTTP failures so a prompt or tool-loop job can use the
//! runtime retry policy. Untagged errors stay fatal: a policy violation and a
//! synthetic middleware failure must not be retried.
use crate::application::runtime::in_memory_runtime::JobExecutionOutcome;
#[cfg(feature = "llm-openai-http")]
use crate::domain::errors::StasisError;

pub(crate) enum ProviderFailure {
    Retryable { after_ms: Option<u64> },
    Terminal,
}

/// 429 and 5xx match the cluster forwarder's transient HTTP statuses.
pub(crate) fn is_retryable_http_status(status: u16) -> bool {
    status == 429 || (500..600).contains(&status)
}

/// `Retry-After` as a delta in seconds. An HTTP-date falls back to job backoff.
#[cfg(feature = "llm-openai-http")]
pub(crate) fn parse_retry_after(value: &str) -> Option<u64> {
    value
        .trim()
        .parse::<u64>()
        .ok()
        .map(|seconds| seconds.saturating_mul(1000))
}

#[cfg(feature = "llm-openai-http")]
pub(crate) fn provider_http_error(
    status: u16,
    retry_after_ms: Option<u64>,
    detail: impl AsRef<str>,
) -> StasisError {
    let class = if is_retryable_http_status(status) {
        "retryable"
    } else {
        "permanent"
    };
    let after = retry_after_ms
        .map(|ms| ms.to_string())
        .unwrap_or_else(|| "none".to_string());
    StasisError::PortFailure(format!(
        "stasis.provider {class} status={status} after_ms={after}: {}",
        detail.as_ref()
    ))
}

#[cfg(feature = "llm-openai-http")]
pub(crate) fn provider_transport_error(detail: impl AsRef<str>) -> StasisError {
    StasisError::PortFailure(format!(
        "stasis.provider retryable status=none after_ms=none: {}",
        detail.as_ref()
    ))
}

pub(crate) fn classify_provider_failure(message: &str) -> ProviderFailure {
    if let Some(parsed) = parse_tag(message) {
        return parsed;
    }
    match sniffed_status(message) {
        Some(status) if is_retryable_http_status(status) => {
            ProviderFailure::Retryable { after_ms: None }
        }
        _ => ProviderFailure::Terminal,
    }
}

pub(crate) fn outcome_from_provider_error(error: &str, diagnostics: String) -> JobExecutionOutcome {
    match classify_provider_failure(error) {
        ProviderFailure::Retryable { after_ms } => JobExecutionOutcome::RetryableFailure {
            message: error.to_string(),
            execution_id: None,
            diagnostics: Some(diagnostics),
            retry_after_ms: after_ms,
        },
        ProviderFailure::Terminal => JobExecutionOutcome::FatalFailure {
            message: error.to_string(),
            execution_id: None,
            diagnostics: Some(diagnostics),
        },
    }
}

fn parse_tag(message: &str) -> Option<ProviderFailure> {
    let rest = message.split("stasis.provider ").nth(1)?;
    let mut tokens = rest.split_whitespace();
    let kind = tokens.next()?;
    let mut saw_status = false;
    let mut after_ms = None;
    for token in tokens {
        let token = token.trim_end_matches(':');
        if let Some(value) = token.strip_prefix("status=") {
            saw_status = true;
            if value != "none" && value.parse::<u16>().is_err() {
                return None;
            }
        } else if let Some(value) = token.strip_prefix("after_ms=") {
            after_ms = if value == "none" {
                None
            } else {
                value.parse().ok()
            };
            break;
        }
    }
    if !saw_status {
        return None;
    }
    match kind {
        "retryable" => Some(ProviderFailure::Retryable { after_ms }),
        "permanent" => Some(ProviderFailure::Terminal),
        _ => None,
    }
}

fn sniffed_status(message: &str) -> Option<u16> {
    let lower = message.to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "http/1.1 ",
        "http/1.0 ",
        "http ",
        "status=",
        "status: ",
        "status ",
    ];
    for marker in MARKERS {
        let mut rest = lower.as_str();
        while let Some(index) = rest.find(marker) {
            let after = rest[index + marker.len()..].trim_start();
            let digits: String = after.chars().take_while(|ch| ch.is_ascii_digit()).collect();
            if digits.len() == 3
                && let Ok(code) = digits.parse::<u16>()
                && (100..600).contains(&code)
            {
                return Some(code);
            }
            rest = &rest[index + marker.len()..];
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tagged_503_is_retryable_and_401_is_terminal() {
        let retry = classify_provider_failure(
            "port failure: stasis.provider retryable status=503 after_ms=none: upstream unavailable",
        );
        assert!(matches!(
            retry,
            ProviderFailure::Retryable { after_ms: None }
        ));
        let limited = classify_provider_failure(
            "stasis.provider retryable status=429 after_ms=2000: slow down",
        );
        assert!(matches!(
            limited,
            ProviderFailure::Retryable {
                after_ms: Some(2000)
            }
        ));
        assert!(matches!(
            classify_provider_failure(
                "stasis.provider permanent status=401 after_ms=none: invalid api key"
            ),
            ProviderFailure::Terminal
        ));
    }

    #[test]
    fn untagged_text_stays_terminal_unless_it_names_a_transient_status() {
        assert!(matches!(
            classify_provider_failure("synthetic middleware failure"),
            ProviderFailure::Terminal
        ));
        assert!(matches!(
            classify_provider_failure("policy violation: blocked"),
            ProviderFailure::Terminal
        ));
        assert!(matches!(
            classify_provider_failure("openai http 503: unavailable"),
            ProviderFailure::Retryable { after_ms: None }
        ));
        assert!(matches!(
            classify_provider_failure("openai http 401: unauthorized"),
            ProviderFailure::Terminal
        ));
        assert!(matches!(
            classify_provider_failure(
                "stasis.provider retryable status=none after_ms=none: connection refused"
            ),
            ProviderFailure::Retryable { after_ms: None }
        ));
    }
}
