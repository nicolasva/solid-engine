//! TLS for a database on another machine. The certificate of the server is always verified: its authority, its dates and its name. There is no
//! setting for less, and no way back to a clear connection.

use std::error::Error;
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect};
use tokio_postgres::Socket;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, InvalidDnsNameError, ServerName};
use tokio_rustls::rustls::{self, CertificateError, ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// What a connection needs to verify the certificate of its server.
#[derive(Clone)]
pub struct Tls(TlsConnector);

impl Tls {
    /// `authority`: a PEM file, with one certificate or several.
    pub fn new(authority: &Path) -> Result<Self, String> {
        let refused = |why: &dyn std::fmt::Display| format!("{}: {why}", authority.display());
        let mut roots = RootCertStore::empty();
        let certificates = CertificateDer::pem_file_iter(authority).map_err(|e| refused(&e))?;
        for certificate in certificates {
            let certificate = certificate.map_err(|e| refused(&e))?;
            roots.add(certificate).map_err(|e| refused(&e))?;
        }
        if roots.is_empty() {
            return Err(refused(&"it has no certificate"));
        }
        let builder = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()));
        let builder = builder.with_safe_default_protocol_versions();
        let mut config = builder
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"postgresql".to_vec()];
        Ok(Self(TlsConnector::from(Arc::new(config))))
    }
}

/// What an operator has to correct, when an error of the driver comes from here. It never has the name of the server.
pub fn explain(cause: &(dyn Error + 'static)) -> Option<&'static str> {
    if cause.to_string() == "server does not support TLS" {
        return Some("the server does not encrypt its connections");
    }
    let refused = cause.downcast_ref::<io::Error>()?.get_ref()?;
    let rustls::Error::InvalidCertificate(why) = refused.downcast_ref()? else {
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

impl MakeTlsConnect<Socket> for Tls {
    type Stream = Stream;
    type TlsConnect = Handshake;
    type Error = InvalidDnsNameError;

    fn make_tls_connect(&mut self, name: &str) -> Result<Handshake, InvalidDnsNameError> {
        let name = ServerName::try_from(name)?.to_owned();
        Ok(Handshake(self.0.clone(), name))
    }
}

pub struct Handshake(TlsConnector, ServerName<'static>);

impl TlsConnect<Socket> for Handshake {
    type Stream = Stream;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Stream>> + Send>>;

    fn connect(self, socket: Socket) -> Self::Future {
        let Self(connector, name) = self;
        Box::pin(async move { Ok(Stream(connector.connect(name, socket).await?)) })
    }
}

pub struct Stream(tokio_rustls::client::TlsStream<Socket>);

impl tokio_postgres::tls::TlsStream for Stream {
    /// The certificate is verified: the authentication does not have to do it again.
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
