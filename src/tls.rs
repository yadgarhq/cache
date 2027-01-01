//! The TLS material of the Valkey hop: the CA bundle and the client leaf
//! (B-V3, ADR-0852, ADR-0845).
//!
//! `redis` takes the CA and the leaf as BYTES and bakes them into the
//! `Client` once (`Client::build_with_tls`), so the files are read once, at
//! boot, in [`crate::ValkeyConfig::from_lookup`]. A renewed leaf reaches the
//! process through the ADR-0523 restart, which is why
//! [`crate::ValkeyConfig::watched_files`] names every file read here.
//!
//! **CHECKED AT BOOT, because `redis` does not check until the first dial,
//! and one failure is silent there.** A CA file that holds no certificate is
//! zero trust anchors and no error in `redis`: every handshake then fails as
//! an unknown issuer, which reads as a broken cache, not as a deployment
//! mistake. So an empty bundle refuses the boot by name (gateway
//! `src/limit/transport.rs`).
//!
//! [`check`] and [`certificates`] take plain paths so that gateway can call
//! them from its own `VALKEY_TLS_*` parse (plan stage C5), and the checks
//! have one implementation in the estate. Errors name the `VALKEY_TLS_*`
//! variable that holds the path, the names gateway uses for the same hop.
//! Such a caller names the same files in its watch set with
//! [`watched_files`], which the ADR-0523 gate knows as the `yadgar_cache::tls`
//! read set (yaadgaar 274).

use std::fmt;
use std::path::Path;

use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::config::ConfigError;

pub(crate) const CA_FILE: &str = "VALKEY_TLS_CA_FILE";
pub(crate) const CLIENT_CERT_FILE: &str = "VALKEY_TLS_CLIENT_CERT_FILE";
pub(crate) const CLIENT_KEY_FILE: &str = "VALKEY_TLS_CLIENT_KEY_FILE";

/// Refuses the boot unless `ca` holds at least one PEM certificate and, when
/// `pair` is given, its certificate file holds a PEM certificate and its key
/// file a PEM private key. The error names the variable and the path, never
/// the content of a file.
pub fn check(ca: &Path, pair: Option<(&Path, &Path)>) -> Result<(), ConfigError> {
    Material::read(ca, pair).map(drop)
}

/// The CA bundle and, when `pair` is given, the client leaf, read as bytes
/// for `redis::Client::build_with_tls`. No content check: call [`check`]
/// first.
pub fn certificates(
    ca: &Path,
    pair: Option<(&Path, &Path)>,
) -> std::io::Result<redis::TlsCertificates> {
    Material::read_with(ca, pair, |path, _| std::fs::read(path)).map(|m| m.certificates())
}

/// Every file [`check`] and [`certificates`] read for the same arguments, in
/// order: the CA, then the client certificate and key when `pair` is given.
/// A caller that passes its own paths adds each to its ADR-0523 watch set with
/// `yadgar_lifecycle::rotate::Inputs::also`, as with
/// [`crate::ValkeyConfig::watched_files`].
pub fn watched_files<'a>(ca: &'a Path, pair: Option<(&'a Path, &'a Path)>) -> Vec<&'a Path> {
    let mut files = vec![ca];
    if let Some((certificate, key)) = pair {
        files.push(certificate);
        files.push(key);
    }
    files
}

/// The checked bytes, read once. `Debug` shows sizes only: the key is a
/// secret.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Material {
    ca: Vec<u8>,
    client: Option<(Vec<u8>, Vec<u8>)>,
}

impl fmt::Debug for Material {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Material")
            .field("ca_bytes", &self.ca.len())
            .field("client", &self.client.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl Material {
    /// THE ONE BYTE READ, shared by [`certificates`] (plain I/O errors) and
    /// [`Material::read`] (errors naming the variable). `read` gets each path
    /// and the variable that names it.
    fn read_with<E>(
        ca: &Path,
        pair: Option<(&Path, &Path)>,
        read: impl Fn(&Path, &str) -> Result<Vec<u8>, E>,
    ) -> Result<Self, E> {
        let ca = read(ca, CA_FILE)?;
        let client = match pair {
            Some((certificate, key)) => Some((
                read(certificate, CLIENT_CERT_FILE)?,
                read(key, CLIENT_KEY_FILE)?,
            )),
            None => None,
        };
        Ok(Self { ca, client })
    }

    /// Reads every file once and checks it. See [`check`].
    pub(crate) fn read(ca: &Path, pair: Option<(&Path, &Path)>) -> Result<Self, ConfigError> {
        let material = Self::read_with(ca, pair, read)?;
        if certificates_in(&material.ca, ca, CA_FILE)?.is_empty() {
            return Err(refuse(
                CA_FILE,
                ca,
                "holds no PEM certificate. That is zero trust anchors, so every handshake \
                 with the cache would fail as an unknown issuer. Point it at the bundle \
                 holding the authority that signed the cache's certificate",
            ));
        }
        if let (Some((certificate, key)), Some((cert_bytes, key_bytes))) = (pair, &material.client)
        {
            check_leaf(certificate, cert_bytes, key, key_bytes)?;
        }
        Ok(material)
    }

    /// The bytes as `redis` takes them.
    pub(crate) fn certificates(&self) -> redis::TlsCertificates {
        redis::TlsCertificates {
            client_tls: self
                .client
                .as_ref()
                .map(|(cert, key)| redis::ClientTlsConfig {
                    client_cert: cert.clone(),
                    client_key: key.clone(),
                }),
            root_cert: Some(self.ca.clone()),
        }
    }
}

/// The client leaf: a PEM certificate, a PEM private key, and a key that
/// belongs to the certificate. A mismatched pair passes every PEM check and
/// then fails each handshake, so it is refused here, naming both variables.
fn check_leaf(
    certificate: &Path,
    cert_bytes: &[u8],
    key: &Path,
    key_bytes: &[u8],
) -> Result<(), ConfigError> {
    let chain = certificates_in(cert_bytes, certificate, CLIENT_CERT_FILE)?;
    if chain.is_empty() {
        return Err(refuse(
            CLIENT_CERT_FILE,
            certificate,
            "holds no PEM certificate, so there is no identity to present to the cache",
        ));
    }
    let private = PrivateKeyDer::from_pem_slice(key_bytes).map_err(|e| {
        refuse(
            CLIENT_KEY_FILE,
            key,
            &format!("holds no PEM private key: {e}"),
        )
    })?;
    let signing = rustls::crypto::ring::sign::any_supported_type(&private).map_err(|e| {
        refuse(
            CLIENT_KEY_FILE,
            key,
            &format!("holds a private key this library cannot use: {e}"),
        )
    })?;
    match rustls::sign::CertifiedKey::new(chain, signing).keys_match() {
        // `Unknown`: the key type cannot report its public half; rustls's own
        // `CertifiedKey::from_der` accepts that too.
        Ok(()) | Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => Ok(()),
        Err(e) => Err(ConfigError::new(
            CLIENT_KEY_FILE,
            format!(
                "names {}, a key that does not belong to the certificate \
                 {CLIENT_CERT_FILE} names ({}): {e}. Point both at one leaf",
                key.display(),
                certificate.display()
            ),
        )),
    }
}

fn refuse(variable: &str, path: &Path, why: &str) -> ConfigError {
    ConfigError::new(variable, format!("names {}, which {why}", path.display()))
}

fn read(path: &Path, variable: &str) -> Result<Vec<u8>, ConfigError> {
    std::fs::read(path).map_err(|e| {
        refuse(
            variable,
            path,
            &format!(
                "cannot be read: {}. TLS to the cache was asked for, so this refuses to \
                 start rather than dialling without it",
                e.kind()
            ),
        )
    })
}

fn certificates_in(
    bytes: &[u8],
    path: &Path,
    variable: &str,
) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    CertificateDer::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| refuse(variable, path, &format!("is not valid PEM: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Every path `Material::read_with` reads, in order, for `ca` and `pair`.
    fn read_paths<'a>(ca: &'a Path, pair: Option<(&'a Path, &'a Path)>) -> Vec<&'a Path> {
        let seen = RefCell::new(Vec::new());
        let _ = Material::read_with(ca, pair, |path, _| {
            seen.borrow_mut().push(path.to_path_buf());
            Ok::<_, ()>(Vec::new())
        });
        let seen = seen.into_inner();
        let all = [Some(ca), pair.map(|p| p.0), pair.map(|p| p.1)];
        seen.iter()
            .map(|p| {
                all.iter()
                    .flatten()
                    .copied()
                    .find(|candidate| *candidate == p.as_path())
                    .expect("read_with read a path it was not given")
            })
            .collect()
    }

    /// THE ACCESSOR IS THE READ SET (yaadgaar 274, ADR-0523). A path the byte
    /// read opens and `watched_files` omits is a boot read no watcher sees.
    #[test]
    fn watched_files_names_every_file_the_read_opens_in_order() {
        let ca = Path::new("/run/valkey/ca.crt");
        let cert = Path::new("/run/valkey/tls.crt");
        let key = Path::new("/run/valkey/tls.key");
        assert_eq!(watched_files(ca, None), read_paths(ca, None));
        assert_eq!(watched_files(ca, None), vec![ca]);
        assert_eq!(
            watched_files(ca, Some((cert, key))),
            read_paths(ca, Some((cert, key)))
        );
        assert_eq!(watched_files(ca, Some((cert, key))), vec![ca, cert, key]);
    }
}
