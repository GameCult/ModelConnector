use std::time::Duration;

use model_connector::{FailureKind, TransportEvent, TransportOutcome, Usage};
use serde_json::Value;
use zeroize::Zeroizing;

use crate::credential::TokenSource;

/// The longest provider message a receipt carries.
pub(crate) const MESSAGE_BYTES: usize = 2048;

/// Builds the HTTP client used by every HTTP backend: global deadline, status
/// errors returned as responses, no redirects (so credentials cannot leak to a
/// redirect target), and no environment proxy lookup.
pub(crate) fn build_agent(deadline: Duration) -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(deadline))
        .http_status_as_error(false)
        .max_redirects(0)
        .proxy(None)
        .build()
        .into()
}

pub(crate) fn read_key(
    keys: Option<&dyn TokenSource>,
    label: &str,
) -> Result<Option<Zeroizing<String>>, (Vec<TransportEvent>, TransportOutcome)> {
    match keys {
        Some(source) => match source.read() {
            Some(key) => Ok(Some(key)),
            None => Err(failed(
                FailureKind::Authentication,
                format!("{label}: the connector has no API key"),
                Some(zero_usage()),
            )),
        },
        None => Ok(None),
    }
}

/// The Persona drain treats `RateLimited`, `Unavailable`, `Timeout` and
/// `Authentication` as outages and every other kind as a strike against the
/// line the turn was waking on. A fault of the key's account or of the path to
/// the API is never the line's.
///
/// 402 is a credential-level fault, not a transient one: the key's account
/// cannot pay and only the operator fixes it, as with 401 and 403, so it is
/// `Authentication`; `Unavailable` would promise that it heals itself.
pub(crate) fn kind_of_status(status: u16) -> FailureKind {
    match status {
        401..=403 => FailureKind::Authentication,
        408 | 504 => FailureKind::Timeout,
        429 => FailureKind::RateLimited,
        300..=399 | 500..=599 => FailureKind::Unavailable,
        400 => FailureKind::InvalidRequest,
        _ => FailureKind::Provider,
    }
}

/// A failure the provider answered: its own type/code and message, bounded and
/// scrubbed of any credential bytes.
pub(crate) fn http_failure(
    label: &str,
    status: u16,
    body: &[u8],
    secret: Option<&str>,
    spend_exhausted: impl FnOnce(u16, &Value) -> bool,
) -> (Vec<TransportEvent>, TransportOutcome) {
    let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let error = if parsed["error"].is_object() {
        &parsed["error"]
    } else {
        &parsed
    };
    let mut message = format!("{label}: HTTP {status}");
    if let Some(kind) = error["type"].as_str().or_else(|| error["code"].as_str()) {
        message.push(' ');
        message.push_str(kind);
    }
    if let Some(text) = error["message"].as_str().filter(|text| !text.is_empty()) {
        message.push_str(": ");
        message.push_str(text);
    }
    if let Some(secret) = secret.filter(|s| !s.is_empty()) {
        message = message.replace(secret, "[redacted]");
    }
    let kind = if spend_exhausted(status, error) {
        FailureKind::Authentication
    } else {
        kind_of_status(status)
    };
    failed(kind, bounded(message), None)
}

/// A failure before an answer: the deadline, the size cap, the connection.
pub(crate) fn transport_failure(
    label: &str,
    error: &ureq::Error,
) -> (Vec<TransportEvent>, TransportOutcome) {
    let (kind, what) = match error {
        ureq::Error::Timeout(_) => (
            FailureKind::Timeout,
            "the deadline passed before a response",
        ),
        ureq::Error::BodyExceedsLimit(_) => {
            (FailureKind::Provider, "the response passed its size cap")
        }
        ureq::Error::BadUri(_) | ureq::Error::Http(_) | ureq::Error::InvalidProxyUrl => {
            (FailureKind::Provider, "the request could not be built")
        }
        _ => (FailureKind::Unavailable, "the API could not be reached"),
    };
    failed(kind, format!("{label}: {what}"), None)
}

pub(crate) fn bounded(mut message: String) -> String {
    if message.len() > MESSAGE_BYTES {
        let mut end = MESSAGE_BYTES;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    message
}

pub(crate) fn zero_usage() -> Usage {
    Usage {
        input_tokens: 0,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 0,
        reasoning_tokens: None,
    }
}

pub(crate) fn failed(
    kind: FailureKind,
    message: String,
    usage: Option<Usage>,
) -> (Vec<TransportEvent>, TransportOutcome) {
    (
        Vec::new(),
        TransportOutcome::Failed {
            kind,
            message,
            usage,
        },
    )
}

#[cfg(test)]
pub(crate) static PROXY_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    use super::{PROXY_ENV_LOCK, build_agent};

    struct EnvRestore {
        http: Option<std::ffi::OsString>,
        https: Option<std::ffi::OsString>,
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: guarded by PROXY_ENV_LOCK across tests touching proxy env vars.
            unsafe {
                match &self.http {
                    Some(v) => std::env::set_var("HTTP_PROXY", v),
                    None => std::env::remove_var("HTTP_PROXY"),
                }
                match &self.https {
                    Some(v) => std::env::set_var("HTTPS_PROXY", v),
                    None => std::env::remove_var("HTTPS_PROXY"),
                }
            }
        }
    }

    #[test]
    fn build_agent_ignores_http_and_https_proxy_env() {
        let _guard = PROXY_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _restore = EnvRestore {
            http: std::env::var_os("HTTP_PROXY"),
            https: std::env::var_os("HTTPS_PROXY"),
        };

        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        proxy_listener.set_nonblocking(true).unwrap();
        let proxy_url = format!("http://{}", proxy_listener.local_addr().unwrap());

        let target_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target_url = format!("http://{}/ok", target_listener.local_addr().unwrap());
        let target_hits = Arc::new(AtomicUsize::new(0));
        let hits = target_hits.clone();
        let handle = thread::spawn(move || {
            let (mut stream, _) = target_listener.accept().unwrap();
            hits.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf);
            let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        });

        // SAFETY: guarded by PROXY_ENV_LOCK.
        unsafe {
            std::env::set_var("HTTP_PROXY", &proxy_url);
            std::env::set_var("HTTPS_PROXY", &proxy_url);
        }

        let agent = build_agent(Duration::from_secs(5));
        let mut resp = agent.get(&target_url).call().unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        let body = resp.body_mut().read_to_string().unwrap();
        assert_eq!(body, "ok");

        handle.join().unwrap();
        assert_eq!(target_hits.load(Ordering::SeqCst), 1);
        assert!(
            matches!(proxy_listener.accept(), Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "proxy listener must never be contacted"
        );
    }
}
