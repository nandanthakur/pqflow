//! TLS for a cluster. The driver connects to nodes the cluster tells it about, by IP address, so
//! a certificate is checked against the hosts the connection lists as well as that address.

use crate::connectors::databases::shared::scan::LibraryError;
use crate::connectors::databases::Connection;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error, RootCertStore, SignatureScheme,
};
use std::sync::Arc;

pub(super) fn config(connection: &Connection) -> Result<Arc<ClientConfig>, LibraryError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = Arc::new(roots(connection.sslrootcert.as_deref())?);
    let chain = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider));
    let mut hosts = Vec::new();
    for host in connection.hosts() {
        hosts.push(ServerName::try_from(host.to_string())?);
    }
    let verifier = ClusterVerifier {
        chain: chain.build()?,
        hosts,
        any_name: connection.sslmode.as_deref() == Some("verify-ca"),
    };
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// The authorities in the file, or the system's.
fn roots(file: Option<&str>) -> Result<RootCertStore, LibraryError> {
    let mut roots = RootCertStore::empty();
    let Some(file) = file else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        return Ok(roots);
    };
    let unreadable = |e: &dyn std::fmt::Display| format!("can't read the sslrootcert {file}: {e}");
    for certificate in CertificateDer::pem_file_iter(file).map_err(|e| unreadable(&e))? {
        let certificate = certificate.map_err(|e| unreadable(&e))?;
        roots.add(certificate).map_err(|e| unreadable(&e))?;
    }
    if roots.is_empty() {
        return Err(unreadable(&"it has no certificate").into());
    }
    Ok(roots)
}

#[derive(Debug)]
struct ClusterVerifier {
    chain: Arc<WebPkiServerVerifier>,
    hosts: Vec<ServerName<'static>>,
    any_name: bool,
}

impl ServerCertVerifier for ClusterVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        address: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let verify = |name: &ServerName<'_>| {
            self.chain
                .verify_server_cert(end_entity, intermediates, name, ocsp_response, now)
        };
        let wrong_name = |e: &Error| {
            matches!(
                e,
                Error::InvalidCertificate(
                    CertificateError::NotValidForName
                        | CertificateError::NotValidForNameContext { .. }
                )
            )
        };
        let mut result = verify(address);
        for host in &self.hosts {
            match &result {
                // The name is checked last, so the rest of the certificate is good.
                Err(e) if wrong_name(e) && self.any_name => {
                    return Ok(ServerCertVerified::assertion())
                }
                Err(e) if wrong_name(e) => result = verify(host),
                _ => return result,
            }
        }
        result
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.chain.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.chain.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.chain.supported_verify_schemes()
    }
}
