//! TLS to Postgres, set by the `sslmode` of DATABASE_URL as libpq reads it, for both connections: the query pool
//! (first loads, evaluations) and the replication stream. Managed Postgres (Neon, Supabase, RDS, Cloud SQL)
//! requires TLS, and the two must agree: a URL that works for one works for the other.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use pgwire_replication::config::{SslMode, TlsConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::{aws_lc_rs, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

/// The TLS parameters of DATABASE_URL.
#[derive(Debug, Clone, PartialEq)]
pub struct Tls {
    pub mode: SslMode,
    /// The CA certificates to trust, as a PEM file: `sslrootcert`, or the system's for `sslrootcert=system` and
    /// when none is given.
    pub root_cert: Option<PathBuf>,
    /// A client certificate and its key (`sslcert`, `sslkey`), for servers that ask for one.
    pub client_cert: Option<(PathBuf, PathBuf)>,
}

/// The parameters libpq knows and tokio-postgres doesn't: they are taken out of the URL and applied here.
const OWN: [&str; 4] = ["sslmode", "sslrootcert", "sslcert", "sslkey"];

/// Where Linux distributions (and Alpine, and macOS) keep the system's CA bundle.
const SYSTEM_BUNDLES: [&str; 4] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
    "/etc/ssl/ca-bundle.pem",
];

impl Tls {
    /// Reads the TLS parameters of a Postgres URL and returns the URL without them, for tokio-postgres.
    pub fn from_url(database_url: &str) -> Result<(Tls, String)> {
        let mut url = url::Url::parse(database_url).context("DATABASE_URL is not a URL")?;
        let get = |k: &str| url.query_pairs().find(|(n, _)| n == k).map(|(_, v)| v.into_owned());
        let root = get("sslrootcert");
        let mode = match get("sslmode").as_deref() {
            Some("disable") => SslMode::Disable,
            // libpq's default.
            Some("allow") | Some("prefer") | None => SslMode::Prefer,
            // With a CA file, libpq checks the server's certificate against it even for `require`.
            Some("require") if root.as_deref().is_some_and(|r| r != "system") => SslMode::VerifyCa,
            Some("require") => SslMode::Require,
            Some("verify-ca") => SslMode::VerifyCa,
            Some("verify-full") => SslMode::VerifyFull,
            Some(other) => bail!("sslmode={other:?} in DATABASE_URL: use disable, prefer, require, verify-ca or verify-full"),
        };
        // `sslrootcert=system` means verify-full unless a mode says otherwise (as in libpq 16).
        let mode = match (get("sslmode"), root.as_deref()) {
            (None, Some("system")) => SslMode::VerifyFull,
            _ => mode,
        };
        let root_cert = match root.as_deref() {
            Some("system") | None => system_bundle(),
            Some(path) => {
                let path = PathBuf::from(path);
                anyhow::ensure!(path.is_file(), "sslrootcert={} in DATABASE_URL: no such file", path.display());
                Some(path)
            }
        };
        let client_cert = match (get("sslcert"), get("sslkey")) {
            (Some(c), Some(k)) => Some((PathBuf::from(c), PathBuf::from(k))),
            (None, None) => None,
            _ => bail!("DATABASE_URL: sslcert and sslkey go together"),
        };
        let rest: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(k, _)| !OWN.contains(&k.as_ref()))
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        if rest.is_empty() {
            url.set_query(None);
        } else {
            url.query_pairs_mut().clear().extend_pairs(rest);
        }
        let tls = Tls { mode, root_cert, client_cert };
        if matches!(tls.mode, SslMode::VerifyCa | SslMode::VerifyFull) && tls.root_cert.is_none() {
            bail!(
                "sslmode={} needs CA certificates: install the system's (ca-certificates), set SSL_CERT_FILE, or give \
                 sslrootcert=/path/to/ca.pem in DATABASE_URL",
                if tls.mode == SslMode::VerifyCa { "verify-ca" } else { "verify-full" }
            );
        }
        Ok((tls, url.into()))
    }

    /// For tokio-postgres, which only knows whether to ask for TLS: the checks are in `client_config`.
    pub fn pg_mode(&self) -> tokio_postgres::config::SslMode {
        use tokio_postgres::config::SslMode as Pg;
        match self.mode {
            SslMode::Disable => Pg::Disable,
            SslMode::Prefer => Pg::Prefer,
            _ => Pg::Require,
        }
    }

    /// The connector of the query pool.
    pub fn connector(&self) -> Result<tokio_postgres_rustls::MakeRustlsConnect> {
        Ok(tokio_postgres_rustls::MakeRustlsConnect::new(self.client_config()?))
    }

    pub fn client_config(&self) -> Result<ClientConfig> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions()?;
        let builder = match self.mode {
            SslMode::VerifyFull => builder.with_root_certificates(self.roots()?),
            SslMode::VerifyCa => builder.dangerous().with_custom_certificate_verifier(Arc::new(ChainOnly(
                WebPkiServerVerifier::builder_with_provider(Arc::new(self.roots()?), provider).build()?,
            ))),
            // `prefer` and `require` encrypt without checking who answers, as in libpq.
            _ => builder.dangerous().with_custom_certificate_verifier(Arc::new(Unchecked(provider))),
        };
        Ok(match &self.client_cert {
            None => builder.with_no_client_auth(),
            Some((cert, key)) => {
                let chain = certs(cert)?;
                let key = PrivateKeyDer::from_pem_file(key).with_context(|| format!("sslkey={}: not a PEM private key", key.display()))?;
                builder
                    .with_client_auth_cert(chain, key)
                    .context("sslcert and sslkey don't make a client certificate")?
            }
        })
    }

    fn roots(&self) -> Result<RootCertStore> {
        let path = self.root_cert.as_deref().context("no CA certificates")?;
        let mut roots = RootCertStore::empty();
        let (added, _) = roots.add_parsable_certificates(certs(path)?);
        anyhow::ensure!(added > 0, "{}: no CA certificate in it", path.display());
        Ok(roots)
    }

    /// The same, for the replication stream.
    pub fn replication(&self) -> TlsConfig {
        let mut tls = TlsConfig {
            mode: self.mode,
            ca_pem_path: self.root_cert.clone(),
            ..TlsConfig::default()
        };
        if let Some((cert, key)) = &self.client_cert {
            tls = tls.with_client_cert(cert, key);
        }
        tls
    }
}

fn certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(|i| i.collect::<Result<Vec<_>, _>>())
        .with_context(|| format!("{}: not a PEM certificate file", path.display()))?;
    anyhow::ensure!(!certs.is_empty(), "{}: no certificate in it", path.display());
    Ok(certs)
}

/// The system's CA bundle: SSL_CERT_FILE, or the first of the usual places that exists.
fn system_bundle() -> Option<PathBuf> {
    if let Some(f) = std::env::var_os("SSL_CERT_FILE") {
        return Some(f.into());
    }
    SYSTEM_BUNDLES.iter().map(PathBuf::from).find(|p| p.is_file())
}

/// verify-ca: the certificate must chain to a trusted CA, whatever host it names.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. })) => {
                Ok(ServerCertVerified::assertion())
            }
            r => r,
        }
    }

    fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(m, c, d)
    }

    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(m, c, d)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// prefer, require: any certificate, though the handshake itself is still checked.
#[derive(Debug)]
struct Unchecked(Arc<CryptoProvider>);

impl ServerCertVerifier for Unchecked {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(url: &str) -> (SslMode, String) {
        let (tls, rest) = Tls::from_url(url).unwrap();
        (tls.mode, rest)
    }

    #[test]
    fn sslmode_as_libpq_reads_it() {
        assert_eq!(parse("postgres://u:p@h/db").0, SslMode::Prefer);
        assert_eq!(parse("postgres://u:p@h/db?sslmode=disable").0, SslMode::Disable);
        // Neon's URLs: the libpq-only parameter goes, the rest stays for tokio-postgres.
        assert_eq!(
            parse("postgres://u:p@ep-x.neon.tech/db?sslmode=require&channel_binding=require"),
            (SslMode::Require, "postgres://u:p@ep-x.neon.tech/db?channel_binding=require".into())
        );
        let ca = std::env::temp_dir().join("shapeline-tls-test-ca.pem");
        std::fs::write(&ca, "").unwrap();
        let with_ca = |mode: &str| parse(&format!("postgres://h/db?sslmode={mode}&sslrootcert={}", ca.display()));
        assert_eq!(with_ca("require"), (SslMode::VerifyCa, "postgres://h/db".into()));
        assert_eq!(with_ca("verify-full").0, SslMode::VerifyFull);
        assert!(Tls::from_url("postgres://h/db?sslmode=verify-full&sslrootcert=/nonexistent.pem").is_err());
        assert!(Tls::from_url("postgres://h/db?sslmode=sometimes").is_err());
        assert!(Tls::from_url("postgres://h/db?sslcert=/a.pem").is_err());
    }
}
