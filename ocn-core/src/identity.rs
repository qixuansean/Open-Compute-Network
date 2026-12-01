use rcgen::{CertificateParams, KeyPair};
use ring::digest::{Context, SHA256};
use std::sync::{Arc, Mutex, OnceLock};
use std::collections::HashSet;
use std::fs;
use std::path::Path;

/// A trusted pairing record binding a node_id to its expected certificate fingerprint.
/// Created on first authenticated connection via token, verified on every subsequent connection.
#[derive(Clone, Debug)]
pub struct PeerPairing {
    /// Maps node_id -> expected cert SHA-256 fingerprint (hex string)
    pub node_id_to_fingerprint: HashSet<(String, String)>,
}

impl PeerPairing {
    /// Empty pairing store, to be populated from peers.json or during first auth.
    pub fn new() -> Self {
        Self {
            node_id_to_fingerprint: HashSet::new(),
        }
    }

    /// Load the persisted pairing file. A missing or empty file yields an empty store.
    ///
    /// Entries with an empty node id or a malformed fingerprint are dropped so a corrupted
    /// file cannot introduce a trust record that was never verified.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::new());
        }
        let bytes = fs::read(path)?;
        if bytes.is_empty() {
            return Ok(Self::new());
        }
        let file: PairingFile = serde_json::from_slice(&bytes)
            .map_err(|error| anyhow::anyhow!("parse pairing file {}: {error}", path.display()))?;
        let mut pairing = Self::new();
        for entry in file.peers {
            if entry.node_id.is_empty() || !is_valid_fingerprint(&entry.fingerprint) {
                continue;
            }
            pairing
                .node_id_to_fingerprint
                .insert((entry.node_id, entry.fingerprint));
        }
        Ok(pairing)
    }

    /// Persist the pairing store as sorted, pretty JSON.
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut peers: Vec<PairingEntry> = self
            .node_id_to_fingerprint
            .iter()
            .map(|(node_id, fingerprint)| PairingEntry {
                node_id: node_id.clone(),
                fingerprint: fingerprint.clone(),
            })
            .collect();
        peers.sort_by(|left, right| {
            left.node_id
                .cmp(&right.node_id)
                .then(left.fingerprint.cmp(&right.fingerprint))
        });
        let encoded = serde_json::to_vec_pretty(&PairingFile { peers })?;
        fs::write(path, encoded)?;
        Ok(())
    }

    /// Add one trusted pair. Rejects empty ids and malformed fingerprints.
    pub fn add(&mut self, node_id: &str, fingerprint: &str) -> bool {
        if node_id.is_empty() || !is_valid_fingerprint(fingerprint) {
            return false;
        }
        self.node_id_to_fingerprint
            .insert((node_id.to_string(), fingerprint.to_string()))
    }

    /// Remove every record for `node_id`; returns how many were removed.
    pub fn remove(&mut self, node_id: &str) -> usize {
        let before = self.node_id_to_fingerprint.len();
        self.node_id_to_fingerprint
            .retain(|(id, _fingerprint)| id != node_id);
        before - self.node_id_to_fingerprint.len()
    }

    /// Sorted `(node_id, fingerprint)` snapshot, suitable for display or export.
    pub fn peers(&self) -> Vec<(String, String)> {
        let mut peers: Vec<(String, String)> = self
            .node_id_to_fingerprint
            .iter()
            .map(|(node_id, fingerprint)| (node_id.clone(), fingerprint.clone()))
            .collect();
        peers.sort();
        peers
    }

    /// Check whether the given node_id and fingerprint are trusted according to this pairing store.
    /// Returns Some(true) if matched, Some(false) if mismatched, None if not found (unpaired).
    pub fn check_pairing(&self, node_id: &str, fingerprint: &str) -> Option<bool> {
        if self.node_id_to_fingerprint.contains(&(node_id.to_string(), fingerprint.to_string())) {
            Some(true)
        } else if self
            .node_id_to_fingerprint
            .iter()
            .any(|(n, f)| n == node_id || f == fingerprint)
        {
            // node_id or fingerprint found but not this specific pair -> mismatch
            Some(false)
        } else {
            // completely unknown pair -> unpaired
            None
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PairingEntry {
    node_id: String,
    fingerprint: String,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct PairingFile {
    #[serde(default)]
    peers: Vec<PairingEntry>,
}

fn is_valid_fingerprint(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Global pairing store for the life of the process.
/// Persisted by the CLI as `<identity-dir>/peers.json`.
pub static PAIRING_STORE: OnceLock<Mutex<PeerPairing>> = OnceLock::new();

pub fn get_pairing_store() -> &'static Mutex<PeerPairing> {
    PAIRING_STORE.get_or_init(|| Mutex::new(PeerPairing::new()))
}

/// Replace the in-memory pairing store with the records from `path`.
pub fn init_pairing_store(path: &Path) -> anyhow::Result<()> {
    let pairing = PeerPairing::load(path)?;
    let mut store = get_pairing_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *store = pairing;
    Ok(())
}

/// Persist the in-memory pairing store to `path`.
pub fn save_pairing_store(path: &Path) -> anyhow::Result<()> {
    let store = get_pairing_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    store.save(path)
}

/// Node cryptographic identity: node_id + certificate DER + private key DER + fingerprint.
/// The fingerprint is SHA-256(DER) and is **never** treated as a node_id.
/// The node_id is a separate trust anchor, established via pairing records.
#[derive(Clone)]
pub struct NodeIdentity {
    pub node_id: String,
    pub cert_der: Vec<u8>,
    pub key_der: Vec<u8>,
    pub fingerprint: String,
}

impl NodeIdentity {
    /// Generate a new self-signed identity with the given node_id as the DNS SAN.
    /// The fingerprint is computed from the certificate DER and stored separately.
    pub fn generate(node_id: &str) -> anyhow::Result<Self> {
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![rcgen::SanType::DnsName(node_id.try_into()?)];
        let key_pair = KeyPair::generate()?;
        let cert = params.self_signed(&key_pair)?;
        let cert_der = cert.der().to_vec();
        let key_der = key_pair.serialize_der();

        let mut context = Context::new(&SHA256);
        context.update(&cert_der);
        let digest = context.finish();
        let fingerprint = hex::encode(digest.as_ref());

        Ok(Self {
            node_id: node_id.to_string(),
            cert_der,
            key_der,
            fingerprint,
        })
    }

    /// Load identity from persisted DER files, or generate if not present.
    /// Storage directory is typically %TEMP%\ocn_identities.
    pub fn load_or_generate<P: AsRef<Path>>(node_id: &str, storage_dir: P) -> anyhow::Result<Self> {
        let dir = storage_dir.as_ref();
        fs::create_dir_all(dir)?;
        let cert_path = dir.join(format!("{}.cert.der", node_id));
        let key_path = dir.join(format!("{}.key.der", node_id));

        if cert_path.exists() && key_path.exists() {
            let cert_der = fs::read(&cert_path)?;
            let key_der = fs::read(&key_path)?;

            let mut context = Context::new(&SHA256);
            context.update(&cert_der);
            let digest = context.finish();
            let fingerprint = hex::encode(digest.as_ref());

            Ok(Self {
                node_id: node_id.to_string(),
                cert_der,
                key_der,
                fingerprint,
            })
        } else {
            let identity = Self::generate(node_id)?;
            fs::write(cert_path, &identity.cert_der)?;
            fs::write(key_path, &identity.key_der)?;
            Ok(identity)
        }
    }

    /// Pure function: compute SHA-256 fingerprint from raw DER bytes.
    /// This is a stateless utility; the result is stored in `self.fingerprint` at generation.
    pub fn cert_fingerprint(der: &[u8]) -> String {
        let mut context = Context::new(&SHA256);
        context.update(der);
        hex::encode(context.finish().as_ref())
    }

    /// Returns the fingerprint of this identity's certificate.
    /// Equivalent to `Self::cert_fingerprint(&self.cert_der)`.
    pub fn fingerprint_from_der(&self) -> String {
        Self::cert_fingerprint(&self.cert_der)
    }

    /// Build a quinn ServerConfig that only allows clients whose cert fingerprint
    /// is in the expected_client_fingerprints set (used for B-1b pairing enforcement).
    pub fn to_server_config(&self, expected_client_fingerprints: Option<HashSet<String>>) -> anyhow::Result<quinn::ServerConfig> {
        let cert = rustls::pki_types::CertificateDer::from(self.cert_der.clone());
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(self.key_der.clone().into());

        #[derive(Debug)]
        struct StrictClientCertVerifier {
            allowed: Option<HashSet<String>>,
        }

        impl rustls::server::danger::ClientCertVerifier for StrictClientCertVerifier {
            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                vec![
                    rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                    rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                    rustls::SignatureScheme::ED25519,
                    rustls::SignatureScheme::RSA_PSS_SHA256,
                ]
            }

            fn verify_client_cert(
                &self,
                end_entity: &rustls::pki_types::CertificateDer<'_>,
                _intermediates: &[rustls::pki_types::CertificateDer<'_>],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
                let mut ctx = Context::new(&SHA256);
                ctx.update(end_entity.as_ref());
                let digest = ctx.finish();
                let fp = hex::encode(digest.as_ref());

                if let Some(ref set) = self.allowed {
                    if !set.contains(&fp) {
                        return Err(rustls::Error::General(format!("Client fingerprint {} not in paired allowed set", fp)));
                    }
                }
                Ok(rustls::server::danger::ClientCertVerified::assertion())
            }

            fn verify_tls12_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls12_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }

            fn verify_tls13_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls13_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }

            fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
                &[]
            }
        }

        let verifier = Arc::new(StrictClientCertVerifier { allowed: expected_client_fingerprints });
        let mut server_crypto = rustls::ServerConfig::builder_with_provider(
            Arc::new(rustls::crypto::ring::default_provider())
        )
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![cert], key)?;

        server_crypto.alpn_protocols = vec![b"ocn-quic-1".to_vec()];
        let server_config = quinn::ServerConfig::with_crypto(Arc::new(quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto)?));
        Ok(server_config)
    }

    /// Build a quinn ClientConfig with an optional expected server fingerprint for pinning.
    pub fn to_client_config(&self, expected_server_fingerprint: Option<String>) -> anyhow::Result<quinn::ClientConfig> {
        let cert = rustls::pki_types::CertificateDer::from(self.cert_der.clone());
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(self.key_der.clone().into());

        #[derive(Debug)]
        struct StrictServerCertVerifier {
            expected: Option<String>,
        }

        impl rustls::client::danger::ServerCertVerifier for StrictServerCertVerifier {
            fn verify_server_cert(
                &self,
                end_entity: &rustls::pki_types::CertificateDer<'_>,
                _intermediates: &[rustls::pki_types::CertificateDer<'_>],
                _server_name: &rustls::pki_types::ServerName<'_>,
                _os_response: &[u8],
                _now: rustls::pki_types::UnixTime,
            ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
                let mut ctx = Context::new(&SHA256);
                ctx.update(end_entity.as_ref());
                let digest = ctx.finish();
                let fp = hex::encode(digest.as_ref());

                if let Some(ref exp) = self.expected {
                    if fp != *exp {
                        return Err(rustls::Error::General(format!("Server fingerprint mismatch: expected {}, got {}", exp, fp)));
                    }
                }
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }

            fn verify_tls12_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls12_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }

            fn verify_tls13_signature(
                &self,
                message: &[u8],
                cert: &rustls::pki_types::CertificateDer<'_>,
                dss: &rustls::DigitallySignedStruct,
            ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
                rustls::crypto::verify_tls13_signature(
                    message,
                    cert,
                    dss,
                    &rustls::crypto::ring::default_provider().signature_verification_algorithms,
                )
            }

            fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
                vec![
                    rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                    rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                    rustls::SignatureScheme::ED25519,
                    rustls::SignatureScheme::RSA_PSS_SHA256,
                ]
            }
        }

        let verifier = Arc::new(StrictServerCertVerifier { expected: expected_server_fingerprint });
        let mut client_crypto = rustls::ClientConfig::builder_with_provider(
            Arc::new(rustls::crypto::ring::default_provider())
        )
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_client_auth_cert(vec![cert], key)?;

        client_crypto.alpn_protocols = vec![b"ocn-quic-1".to_vec()];
        let client_config = quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(client_crypto)?));
        Ok(client_config)
    }
}

#[cfg(test)]
mod pairing_store_tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_path(label: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        // Keep test state under the crate target directory; the OS temp directory can be
        // restricted by endpoint policy on some machines.
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..").join("target")
            .join("test-tmp")
            .join(format!("pairing-{label}-{}-{unique}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir.join("peers.json")
    }

    #[test]
    fn missing_file_is_empty_store() {
        let path = temp_path("missing");
        let pairing = PeerPairing::load(&path).expect("load missing file");
        assert!(pairing.peers().is_empty());
        assert_eq!(pairing.check_pairing("node-a", &"a".repeat(64)), None);
    }

    #[test]
    fn add_save_load_roundtrip() {
        let path = temp_path("roundtrip");
        let mut pairing = PeerPairing::load(&path).expect("load");
        assert!(pairing.add("node-a", &"a".repeat(64)));
        assert!(!pairing.add("node-b", "not-a-fingerprint"));
        assert!(!pairing.add("", &"b".repeat(64)));
        pairing.save(&path).expect("save");

        let mut loaded = PeerPairing::load(&path).expect("reload");
        assert_eq!(loaded.check_pairing("node-a", &"a".repeat(64)), Some(true));
        assert_eq!(loaded.peers().len(), 1);
        assert_eq!(loaded.remove("node-a"), 1);
        assert!(loaded.peers().is_empty());
    }

    #[test]
    fn malformed_entries_are_dropped_on_load() {
        let path = temp_path("malformed");
        fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        let good = "A".repeat(64);
        let bad_short = "abcd".to_string();
        let good_id = "good".to_string();
        let payload = format!(
            "{{\"peers\":[\
             {{\"node_id\":\"{good_id}\",\"fingerprint\":\"{good}\"}},\
             {{\"node_id\":\"short\",\"fingerprint\":\"{bad_short}\"}},\
             {{\"node_id\":\"\",\"fingerprint\":\"{good}\"}}\
             ]}}"
        );
        fs::write(&path, payload).expect("write");

        let pairing = PeerPairing::load(&path).expect("load");
        assert_eq!(pairing.peers(), vec![(good_id, good)]);
    }

    #[test]
    fn save_is_deterministic() {
        let first = temp_path("stable-a");
        let second = temp_path("stable-b");
        let mut pairing = PeerPairing::new();
        pairing.add("node-b", &"b".repeat(64));
        pairing.add("node-a", &"a".repeat(64));
        pairing.save(&first).expect("save first");
        pairing.save(&second).expect("save second");
        assert_eq!(fs::read(&first).expect("read first"), fs::read(&second).expect("read second"));
    }
}