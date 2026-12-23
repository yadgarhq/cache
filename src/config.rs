//! Configuration: the per-consumer `<P>_CACHE_*` settings and the shared
//! Valkey hop (`YADGAR_VALKEY_*`, `VALKEY_TLS_*`).
//!
//! Every setting is required in the environment with no compiled-in default
//! (ADR-0569). A malformed value refuses the boot and names the variable. The
//! hop contract is gateway's, with the same variable names (ADR-0845,
//! ADR-0852). Checks on the content of the TLS files belong to a later stage;
//! this parse checks presence and shape, and reads the password file. TLS
//! files set while TLS is off are a warning, not an error.

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// A configuration mistake. The message names the variable; it never holds
/// the content of a file.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{variable}: {detail}")]
pub struct ConfigError {
    variable: String,
    detail: String,
}

impl ConfigError {
    fn new(variable: &str, detail: impl Into<String>) -> Self {
        Self {
            variable: variable.to_owned(),
            detail: detail.into(),
        }
    }

    /// A TLS hop, which this release cannot dial: TLS arrives in C3.
    pub(crate) fn tls_unsupported() -> Self {
        Self::new(
            TLS_ENABLED,
            "is \"1\", and this release of yadgar-cache has no TLS (it arrives in \
             stage C3). It never falls back to cleartext: pin a release with TLS",
        )
    }

    /// The variable the mistake is in.
    pub fn variable(&self) -> &str {
        &self.variable
    }
}

type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

fn required(lookup: Lookup<'_>, name: &str) -> Result<String, ConfigError> {
    lookup(name)
        .ok_or_else(|| ConfigError::new(name, "is not set, and it has no default (ADR-0569)"))
}

/// A value that counts as set only when it is present and not empty.
fn optional(lookup: Lookup<'_>, name: &str) -> Option<String> {
    lookup(name).filter(|v| !v.is_empty())
}

/// A `VALKEY_TLS_*` value, trimmed of whitespace and set only when not
/// empty, as gateway's `UpstreamTls::from_lookup` reads the same variables.
fn tls_var(lookup: Lookup<'_>, name: &str) -> Option<String> {
    lookup(name)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// Exactly `"1"` or `"0"` (ADR-0845's shape).
fn switch(lookup: Lookup<'_>, name: &str) -> Result<bool, ConfigError> {
    parse_switch(name, required(lookup, name)?)
}

fn parse_switch(name: &str, raw: String) -> Result<bool, ConfigError> {
    match raw.as_str() {
        "1" => Ok(true),
        "0" => Ok(false),
        other => Err(ConfigError::new(
            name,
            format!("is {other:?}; only \"1\" and \"0\" parse"),
        )),
    }
}

/// Only ASCII digits: `str::parse` alone also takes a leading `+`.
fn all_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn ranged(lookup: Lookup<'_>, name: &str, min: u64, max: u64) -> Result<u64, ConfigError> {
    let raw = required(lookup, name)?;
    let out_of_range = || {
        ConfigError::new(
            name,
            format!("is {raw:?}; it must be an integer {min} to {max}"),
        )
    };
    if !all_digits(&raw) {
        return Err(out_of_range());
    }
    let value: u64 = raw.parse().map_err(|_| out_of_range())?;
    if (min..=max).contains(&value) {
        Ok(value)
    } else {
        Err(out_of_range())
    }
}

/// The largest TTL: 30 days.
const TTL_SECONDS_MAX: u64 = 2_592_000;
const MAX_ENTRY_BYTES_MIN: u64 = 64;
const MAX_ENTRY_BYTES_MAX: u64 = 1_048_576;
const TIMEOUT_MS_MAX: u64 = 1_000;

/// A consumer's cache settings, read from `<PREFIX>_CACHE_*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheSettings {
    enabled: bool,
    ttl: Duration,
    max_entry_bytes: usize,
    timeout: Duration,
}

impl CacheSettings {
    /// Reads `<prefix>_CACHE_ENABLED`, `_TTL_SECONDS`, `_MAX_ENTRY_BYTES` and
    /// `_TIMEOUT_MS`. All four are required, also when the cache is disabled.
    pub fn from_lookup(
        prefix: &str,
        lookup: &impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let name = |suffix: &str| format!("{prefix}_CACHE_{suffix}");
        let enabled = switch(lookup, &name("ENABLED"))?;
        let ttl = ranged(lookup, &name("TTL_SECONDS"), 1, TTL_SECONDS_MAX)?;
        let max_entry = ranged(
            lookup,
            &name("MAX_ENTRY_BYTES"),
            MAX_ENTRY_BYTES_MIN,
            MAX_ENTRY_BYTES_MAX,
        )?;
        let timeout = ranged(lookup, &name("TIMEOUT_MS"), 1, TIMEOUT_MS_MAX)?;
        Ok(Self {
            enabled,
            ttl: Duration::from_secs(ttl),
            // At most 1,048,576, so it fits in every usize Rust supports.
            max_entry_bytes: max_entry as usize,
            timeout: Duration::from_millis(timeout),
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    pub fn max_entry_bytes(&self) -> usize {
        self.max_entry_bytes
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

const ADDR: &str = "YADGAR_VALKEY_ADDR";
const PASSWORD_FILE: &str = "YADGAR_VALKEY_PASSWORD_FILE";
const TLS_ENABLED: &str = "VALKEY_TLS_ENABLED";
const TLS_CA_FILE: &str = "VALKEY_TLS_CA_FILE";
const TLS_CLIENT_CERT_FILE: &str = "VALKEY_TLS_CLIENT_CERT_FILE";
const TLS_CLIENT_KEY_FILE: &str = "VALKEY_TLS_CLIENT_KEY_FILE";
const TLS_DOMAIN: &str = "VALKEY_TLS_DOMAIN";

/// The Valkey password. `Debug` never prints it.
#[derive(Clone, PartialEq, Eq)]
pub struct Password(String);

impl Password {
    /// The password itself, for AUTH. Never log it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Password(<redacted>)")
    }
}

/// The TLS files of the hop: the CA, and the client leaf when one is set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    ca: PathBuf,
    client: Option<(PathBuf, PathBuf)>,
}

impl TlsFiles {
    pub fn ca(&self) -> &Path {
        &self.ca
    }

    pub fn client_certificate(&self) -> Option<&Path> {
        self.client.as_ref().map(|(cert, _)| cert.as_path())
    }

    pub fn client_key(&self) -> Option<&Path> {
        self.client.as_ref().map(|(_, key)| key.as_path())
    }
}

/// The shared Valkey hop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyConfig {
    addr: String,
    tls: Option<TlsFiles>,
    password: Option<(PathBuf, Password)>,
}

impl ValkeyConfig {
    /// Reads `YADGAR_VALKEY_ADDR`, `YADGAR_VALKEY_PASSWORD_FILE` and the
    /// `VALKEY_TLS_*` variables, and reads the password file once.
    pub fn from_lookup(lookup: &impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        if tls_var(lookup, TLS_DOMAIN).is_some() {
            return Err(ConfigError::new(
                TLS_DOMAIN,
                "is set, and the cache hop cannot honour it: the `redis` crate verifies \
                 against the host it dials and has no override. Unset it.",
            ));
        }
        let addr = addr(lookup)?;
        let enabled = tls_var(lookup, TLS_ENABLED).ok_or_else(|| {
            ConfigError::new(
                TLS_ENABLED,
                "is not set, and it has no default (ADR-0569, ADR-0845)",
            )
        })?;
        let tls = if parse_switch(TLS_ENABLED, enabled)? {
            Some(tls_files(lookup)?)
        } else {
            warn_if_cleartext_with_files(lookup);
            None
        };
        let password = match optional(lookup, PASSWORD_FILE) {
            Some(path) => Some(read_password(PathBuf::from(path))?),
            None => None,
        };
        Ok(Self {
            addr,
            tls,
            password,
        })
    }

    /// `host:port` as configured.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// `None` when `VALKEY_TLS_ENABLED` is `"0"`.
    pub fn tls(&self) -> Option<&TlsFiles> {
        self.tls.as_ref()
    }

    /// `None` when no password file is set: no AUTH.
    pub fn password(&self) -> Option<&Password> {
        self.password.as_ref().map(|(_, password)| password)
    }

    /// Every file read at boot, in order: CA, client certificate, client key,
    /// password. The consumer adds each to its ADR-0523 watch set with
    /// `yadgar_lifecycle::rotate::Inputs::also`.
    pub fn watched_files(&self) -> Vec<&Path> {
        let mut files = Vec::new();
        if let Some(tls) = &self.tls {
            files.push(tls.ca());
            files.extend(tls.client_certificate());
            files.extend(tls.client_key());
        }
        if let Some((path, _)) = &self.password {
            files.push(path.as_path());
        }
        files
    }
}

/// `host:port`, both parts present, the port a number. The host holds no
/// '@', '/' (so no scheme) or whitespace, so userinfo (a password) can never be
/// stored here. The error never echoes the value: a mistaken URL can carry a
/// password, and the error reaches the boot log.
fn addr(lookup: Lookup<'_>) -> Result<String, ConfigError> {
    let raw = required(lookup, ADDR)?;
    let shaped = raw.rsplit_once(':').is_some_and(|(host, port)| {
        !host.is_empty()
            && !host
                .chars()
                .any(|c| c == '@' || c == '/' || c.is_whitespace())
            && all_digits(port)
            && port.parse::<u16>().is_ok()
    });
    if shaped {
        Ok(raw)
    } else {
        Err(ConfigError::new(
            ADDR,
            "must be host:port, with no scheme, userinfo, '/' or whitespace \
             (the value is not shown: it may hold a password)",
        ))
    }
}

/// TLS files set while `VALKEY_TLS_ENABLED` is `"0"`: not an error (leaving
/// the files in place is how a cut-over is reverted), but a line, as
/// gateway's `src/upstream/tls.rs` writes one. A hop the operator believes is
/// encrypted, and is not, shows in the boot log.
fn warn_if_cleartext_with_files(lookup: Lookup<'_>) {
    if [TLS_CA_FILE, TLS_CLIENT_CERT_FILE, TLS_CLIENT_KEY_FILE]
        .iter()
        .any(|name| tls_var(lookup, name).is_some())
    {
        tracing::warn!(
            "{TLS_CA_FILE}, {TLS_CLIENT_CERT_FILE} or {TLS_CLIENT_KEY_FILE} is set but \
             {TLS_ENABLED} is \"0\", \
             so the cache hop is dialled in CLEARTEXT and presents no identity"
        );
    }
}

fn tls_files(lookup: Lookup<'_>) -> Result<TlsFiles, ConfigError> {
    let ca = tls_var(lookup, TLS_CA_FILE).ok_or_else(|| {
        ConfigError::new(
            TLS_CA_FILE,
            format!("is not set, and {TLS_ENABLED} is \"1\""),
        )
    })?;
    let cert = tls_var(lookup, TLS_CLIENT_CERT_FILE);
    let key = tls_var(lookup, TLS_CLIENT_KEY_FILE);
    let both_or_neither = |missing: &str, present: &str| {
        ConfigError::new(
            missing,
            format!("is not set, and {present} is: set both or neither"),
        )
    };
    let client = match (cert, key) {
        (Some(cert), Some(key)) => Some((PathBuf::from(cert), PathBuf::from(key))),
        (None, None) => None,
        (Some(_), None) => return Err(both_or_neither(TLS_CLIENT_KEY_FILE, TLS_CLIENT_CERT_FILE)),
        (None, Some(_)) => return Err(both_or_neither(TLS_CLIENT_CERT_FILE, TLS_CLIENT_KEY_FILE)),
    };
    Ok(TlsFiles {
        ca: PathBuf::from(ca),
        client,
    })
}

/// Reads the password file and trims every trailing `\n` and `\r`, exactly as
/// gateway does (`src/boot/config.rs`): both read the same `valkey-password`
/// Secret, so a different rule is a silent WRONGPASS. Errors name the
/// variable and the path, never the content.
fn read_password(path: PathBuf) -> Result<(PathBuf, Password), ConfigError> {
    let shown = path.display().to_string();
    let refuse = |why: &str| ConfigError::new(PASSWORD_FILE, format!("names {shown}, which {why}"));
    let bytes =
        std::fs::read(&path).map_err(|e| refuse(&format!("cannot be read: {}", e.kind())))?;
    let text = String::from_utf8(bytes).map_err(|_| refuse("is not UTF-8"))?;
    let trimmed = text.trim_end_matches(['\n', '\r']);
    if trimmed.is_empty() {
        return Err(refuse("is empty. A blank password is refused"));
    }
    let password = Password(trimmed.to_owned());
    Ok((path, password))
}
