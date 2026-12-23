//! The warning cadence (one per `Cache` per 60 s, never a key or a payload)
//! and the N3 warning: TLS files set while `VALKEY_TLS_ENABLED` is "0".

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use yadgar_cache::{Bound, Cache, KeyBuilder, Kind, ValkeyConfig};

/// Every line logged in this binary. Global, so lines from spawned tasks on
/// any worker thread are captured; each test filters on its own marker.
fn captured() -> Arc<Mutex<Vec<u8>>> {
    static LINES: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LINES
        .get_or_init(|| {
            let lines = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&lines);
            tracing_subscriber::fmt()
                .with_writer(move || Sink(Arc::clone(&sink)))
                .with_ansi(false)
                .init();
            lines
        })
        .clone()
}

struct Sink(Arc<Mutex<Vec<u8>>>);

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn lines_with(marker: &str) -> Vec<String> {
    let bytes = captured()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(marker))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn a_hundred_faults_in_a_minute_log_one_warning_with_no_key_or_payload() {
    captured();
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr");
    let ns = support::ns("logsfault");
    let cache = Cache::new(
        ns.clone(),
        support::settings(1_000, 1_024),
        support::hop(&addr.to_string()),
    );
    let part = b"secret-part-bytes";
    let key = KeyBuilder::new(&ns, &Kind::new("test").expect("kind"))
        .part(part)
        .finish();

    for _ in 0..50 {
        cache
            .get_many(std::slice::from_ref(&key), Bound::Timeout)
            .await;
        cache
            .put_many(vec![(key.clone(), b"secret-payload".to_vec())])
            .await;
    }

    let warnings: Vec<String> = lines_with("logsfault")
        .into_iter()
        .filter(|l| l.contains("WARN"))
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    let line = &warnings[0];
    assert!(line.contains("op="), "names the operation: {line}");
    assert!(line.contains("fault="), "names the fault class: {line}");
    let hash = key.as_str().rsplit(':').next().expect("hash");
    for secret in [key.as_str(), hash, "secret-part-bytes", "secret-payload"] {
        assert!(!line.contains(secret), "{secret:?} leaked: {line}");
    }
}

fn cleartext_warnings() -> usize {
    lines_with("VALKEY_TLS_ENABLED")
        .iter()
        .filter(|l| l.contains("WARN") && l.contains("CLEARTEXT"))
        .count()
}

fn parse_with(extra: Option<(&'static str, &'static str)>) {
    let config = ValkeyConfig::from_lookup(&|name| match name {
        "YADGAR_VALKEY_ADDR" => Some("n3host:6379".to_owned()),
        "VALKEY_TLS_ENABLED" => Some("0".to_owned()),
        n if extra.is_some_and(|(var, _)| var == n) => extra.map(|(_, path)| path.to_owned()),
        _ => None,
    });
    assert!(config.expect("not an error").tls().is_none());
}

/// One test, because the warning carries no per-test marker and tests in a
/// binary run in parallel.
#[test]
fn tls_files_with_tls_off_warn_that_the_hop_is_cleartext() {
    captured();
    parse_with(None);
    assert_eq!(cleartext_warnings(), 0, "no TLS file set: no warning");
    parse_with(Some(("VALKEY_TLS_CA_FILE", "/n3/ca.pem")));
    assert_eq!(cleartext_warnings(), 1);
    parse_with(Some(("VALKEY_TLS_CLIENT_CERT_FILE", "/n3/tls.crt")));
    assert_eq!(cleartext_warnings(), 2);
    parse_with(Some(("VALKEY_TLS_CLIENT_KEY_FILE", "/n3/tls.key")));
    assert_eq!(cleartext_warnings(), 3);
}
