//! A real TLS Valkey per case, as gateway's `tests/valkey_tls.rs`: each case
//! mints an authority and leaves with rcgen, writes them to a fresh
//! directory, and starts `valkey/valkey:9.1.1`. The files are copied in
//! (`docker create`, `docker cp`, `docker start`) rather than bind-mounted,
//! so no host path is exposed to the engine. The
//! container serves ONLY TLS on 6380 (`--port 0` closes the plaintext
//! listener, so a dial that reaches the wrong port, or falls back to
//! cleartext, fails), and is removed on drop, also on a panic.
//!
//! **A LOOPBACK ADDRESS PER CASE, NOT A FIXED HOST PORT ON 127.0.0.1.** The
//! library dials `host:6380` whatever port the address names, so the host
//! side must be port 6380. Gateway publishes `127.0.0.1:6380` and serialises
//! its cases with an in-process mutex, and two suite runs on one host
//! collide (yaadgaar #632). Here each case publishes 6380 on its own
//! `127.A.B.C` (all of 127/8 is loopback on Linux), drawn from the process
//! id, the clock and a counter, and the server leaf names that address. Cases
//! run in parallel, and so do suite runs.
//!
//! **IT FAILS, NOT SKIPS, WITHOUT DOCKER.** A suite that turns green where it
//! cannot run is coverage that is not there.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, SanType,
};
use yadgar_cache::{ConfigError, ValkeyConfig};

/// The image platform vendors, as gateway's suite runs.
const IMAGE: &str = "docker.io/valkey/valkey:9.1.1";

/// The estate Valkey's TLS port. Duplicated from the library on purpose: this
/// is independent proof that the library dials the port a real server
/// serves TLS on.
pub const TLS_PORT: u16 = 6380;

/// How long a container may take to print its ready line.
const READY: Duration = Duration::from_secs(60);

static SEQUENCE: AtomicU32 = AtomicU32::new(0);

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_nanos()
}

fn unique(label: &str) -> String {
    format!(
        "cache-valkey-tls-{label}-{}-{}-{}",
        std::process::id(),
        nanos(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

/// A loopback address no other case of any run is likely to hold: never
/// 127.0.0.x, where a developer's own services listen.
pub fn loopback() -> Ipv4Addr {
    let seed = u64::from(std::process::id()).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (nanos() as u64)
        ^ u64::from(SEQUENCE.fetch_add(1, Ordering::Relaxed)).wrapping_mul(0x0100_0193);
    let [a, b, c, ..] = seed.to_le_bytes();
    Ipv4Addr::new(127, a.max(1), b, c.clamp(1, 254))
}

/// An authority, and what it signs.
pub struct Authority {
    issuer: CertifiedIssuer<'static, KeyPair>,
}

impl Authority {
    pub fn new(name: &str) -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params.distinguished_name.push(DnType::CommonName, name);
        let issuer = CertifiedIssuer::self_signed(params, KeyPair::generate().expect("a key"))
            .expect("a self-signed authority");
        Self { issuer }
    }

    pub fn pem(&self) -> String {
        self.issuer.pem()
    }

    /// A server leaf whose only name is `ip`.
    fn server_leaf(&self, ip: Ipv4Addr) -> (String, String) {
        let key = KeyPair::generate().expect("a key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("params");
        params.subject_alt_names.push(SanType::IpAddress(ip.into()));
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.distinguished_name.push(DnType::CommonName, "valkey");
        let cert = params.signed_by(&key, &self.issuer).expect("a server leaf");
        (cert.pem(), key.serialize_pem())
    }

    /// A client leaf, as cert-manager issues `<module>-client-tls`.
    pub fn client_leaf(&self) -> (String, String) {
        let key = KeyPair::generate().expect("a key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("params");
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.distinguished_name.push(DnType::CommonName, "cache");
        let cert = params.signed_by(&key, &self.issuer).expect("a client leaf");
        (cert.pem(), key.serialize_pem())
    }
}

/// A directory of files, deleted on drop.
pub struct Dir(PathBuf);

impl Dir {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(unique("files"));
        std::fs::create_dir_all(&path).expect("the file directory");
        Self(path)
    }

    pub fn write(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).expect("a file");
        path
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One case: an authority, a loopback address, the server's files and a
/// client leaf, all in one directory.
pub struct Case {
    pub authority: Authority,
    pub ip: Ipv4Addr,
    pub dir: Dir,
    pub ca: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

impl Case {
    /// The server leaf names the address the client dials.
    pub fn new() -> Self {
        Self::with_server_name(None)
    }

    /// The server leaf names `name` instead of the dialled address, when
    /// given: the hostname-verification case.
    pub fn with_server_name(name: Option<Ipv4Addr>) -> Self {
        let authority = Authority::new("cache test authority");
        let ip = loopback();
        let dir = Dir::new();
        let (server, server_key) = authority.server_leaf(name.unwrap_or(ip));
        dir.write("server.pem", server.as_bytes());
        dir.write("server-key.pem", server_key.as_bytes());
        let ca = dir.write("ca.pem", authority.pem().as_bytes());
        let (client, client_key) = authority.client_leaf();
        let client_cert = dir.write("client.pem", client.as_bytes());
        let client_key = dir.write("client-key.pem", client_key.as_bytes());
        Self {
            authority,
            ip,
            dir,
            ca,
            client_cert,
            client_key,
        }
    }

    /// `host:port` as a chart names it: the plaintext port, never dialled
    /// under TLS.
    pub fn addr(&self) -> String {
        format!("{}:6379", self.ip)
    }

    /// Starts the server: TLS only, the client leaf required, and
    /// `requirepass` when a password is given (on argv, so no config-file
    /// parsing touches it).
    pub fn start(&self, password: Option<&str>) -> Server {
        Server::start(self, password)
    }

    /// The `VALKEY_TLS_*` variables of this case, the full client leaf
    /// included, plus `extra`.
    pub fn vars(&self, extra: &[(&str, String)]) -> HashMap<String, String> {
        let mut vars: HashMap<String, String> = [
            ("YADGAR_VALKEY_ADDR", self.addr()),
            ("VALKEY_TLS_ENABLED", "1".to_owned()),
            ("VALKEY_TLS_CA_FILE", display(&self.ca)),
            ("VALKEY_TLS_CLIENT_CERT_FILE", display(&self.client_cert)),
            ("VALKEY_TLS_CLIENT_KEY_FILE", display(&self.client_key)),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        for (k, v) in extra {
            vars.insert((*k).to_owned(), v.clone());
        }
        vars
    }
}

pub fn display(path: &std::path::Path) -> String {
    path.to_str().expect("a UTF-8 path").to_owned()
}

/// The hop parsed from `vars`, as a consumer's boot parses it.
pub fn hop(vars: &HashMap<String, String>) -> Result<ValkeyConfig, ConfigError> {
    ValkeyConfig::from_lookup(&|name| vars.get(name).cloned())
}

/// One `valkey` in a container, removed on drop.
pub struct Server {
    name: String,
}

impl Server {
    fn start(case: &Case, password: Option<&str>) -> Self {
        let name = unique("server");
        let publish = format!("{}:{TLS_PORT}:{TLS_PORT}", case.ip);
        let port = TLS_PORT.to_string();
        let mut args = vec![
            "create",
            "--name",
            &name,
            "--label",
            "cache-c3-test",
            "-p",
            &publish,
            IMAGE,
            "--port",
            "0",
            "--tls-port",
            &port,
            "--tls-cert-file",
            "/certs/server.pem",
            "--tls-key-file",
            "/certs/server-key.pem",
            "--tls-ca-cert-file",
            "/certs/ca.pem",
            "--tls-auth-clients",
            "yes",
            "--save",
            "",
            "--appendonly",
            "no",
        ];
        if let Some(password) = password {
            args.extend(["--requirepass", password]);
        }
        docker(&args);
        let server = Self { name };
        let source = format!("{}/.", case.dir.0.display());
        docker(&["cp", &source, &format!("{}:/certs", server.name)]);
        docker(&["start", &server.name]);
        server.wait_until_ready();
        server
    }

    fn wait_until_ready(&self) {
        let deadline = Instant::now() + READY;
        loop {
            let out = Command::new("docker")
                .args(["logs", &self.name])
                .output()
                .expect("docker logs");
            let log = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if log.contains("Ready to accept connections tls") {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "valkey never became ready:\n{log}"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// Runs docker and fails the test, naming the command, unless it succeeds.
fn docker(args: &[&str]) {
    let out = Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|e| {
            panic!(
                "docker could not be run ({e}). This suite stands a real Valkey up and FAILS \
             rather than skips without one; run it where docker is."
            )
        });
    assert!(
        out.status.success(),
        "docker {} failed: {}",
        args.first().copied().unwrap_or_default(),
        String::from_utf8_lossy(&out.stderr)
    );
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.name])
            .output();
    }
}
