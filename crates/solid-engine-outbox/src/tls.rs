//! TLS for a database on another machine. The certificate of the server is always verified: its authority, its dates and its name. There is no
//! setting for less, and no way back to a clear connection.

use std::io;
use std::path::Path;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::{self, CertificateError, RootCertStore};

/// Those who can sign the certificate of a server.
pub struct Authority {
    #[cfg(feature = "postgres")]
    pub roots: RootCertStore,
    /// Their file.
    #[cfg(feature = "mariadb")]
    pub text: Vec<u8>,
}

impl Authority {
    /// A PEM file, with one certificate or several.
    pub fn read(path: &Path) -> Result<Self, String> {
        let refused = |why: &dyn std::fmt::Display| format!("{}: {why}", path.display());
        let text = std::fs::read(path).map_err(|e| refused(&e))?;
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(&text) {
            let certificate = certificate.map_err(|e| refused(&e))?;
            roots.add(certificate).map_err(|e| refused(&e))?;
        }
        if roots.is_empty() {
            return Err(refused(&"it has no certificate"));
        }
        Ok(Self {
            #[cfg(feature = "postgres")]
            roots,
            #[cfg(feature = "mariadb")]
            text,
        })
    }
}

/// What an operator has to correct, when a connection fails because of a certificate. It never has the name of the server.
pub fn explain(cause: &io::Error) -> Option<&'static str> {
    let rustls::Error::InvalidCertificate(why) = cause.get_ref()?.downcast_ref()? else {
        return None;
    };
    use CertificateError::*;
    Some(match why {
        Expired | ExpiredContext { .. } => "the certificate of the server has expired",
        NotValidYet | NotValidYetContext { .. } => {
            "the certificate of the server is not valid yet, on the clock of this machine"
        }
        NotValidForName | NotValidForNameContext { .. } => {
            "the certificate of the server is for another name"
        }
        UnknownIssuer => "the certificate of the server does not come from the authority of tls_ca",
        _ => "the certificate of the server is refused",
    })
}
