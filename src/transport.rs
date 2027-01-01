//! A client's byte stream, plain or TLS, over a non-blocking socket.

use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use mio::event::Source;
use mio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use mio::net::{UnixListener, UnixStream};
use mio::{Interest, Registry, Token};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection};

/// Loads the server's certificate and key. With `client_ca`, clients must show
/// a certificate signed by it.
pub fn tls_config(
    cert: &Path,
    key: &Path,
    client_ca: Option<&Path>,
) -> io::Result<Arc<ServerConfig>> {
    let fail = |what: &Path, e: &dyn std::fmt::Display| {
        io::Error::other(format!("{}: {e}", what.display()))
    };
    let certificates = |path: &Path| {
        CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| fail(path, &e))
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?;
    let builder = match client_ca {
        Some(path) => {
            let mut roots = RootCertStore::empty();

            for certificate in certificates(path)? {
                roots.add(certificate).map_err(|e| fail(path, &e))?;
            }

            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| fail(path, &e))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };

    let private_key = PrivateKeyDer::from_pem_file(key).map_err(|e| fail(key, &e))?;
    builder
        .with_single_cert(certificates(cert)?, private_key)
        .map(Arc::new)
        .map_err(|e| fail(cert, &e))
}

/// For reaching a primary whose certificate `ca` signed. `identity` is shown if
/// the primary asks for a client certificate.
pub fn tls_client_config(
    ca: &Path,
    identity: Option<(&Path, &Path)>,
) -> io::Result<Arc<ClientConfig>> {
    let fail = |what: &Path, e: &dyn std::fmt::Display| {
        io::Error::other(format!("{}: {e}", what.display()))
    };
    let certificates = |path: &Path| {
        CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| fail(path, &e))
    };
    let mut roots = RootCertStore::empty();

    for certificate in certificates(ca)? {
        roots.add(certificate).map_err(|e| fail(ca, &e))?;
    }

    trusting(roots, identity)
}

/// As `tls_client_config`, trusting the authorities that the system does, or
/// those of `SSL_CERT_FILE` or `SSL_CERT_DIR` if one is set.
#[cfg(feature = "cli")]
pub fn tls_client_config_of_system(
    identity: Option<(&Path, &Path)>,
) -> io::Result<Arc<ClientConfig>> {
    let found = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    // One that cannot be read is no reason to refuse the rest.
    roots.add_parsable_certificates(found.certs);

    if roots.is_empty() {
        let why = found.errors.first().map(ToString::to_string);
        let why = why.unwrap_or_else(|| "there are none".to_string());
        return Err(io::Error::other(format!(
            "no certificate authority of the system: {why}"
        )));
    }

    trusting(roots, identity)
}

fn trusting(
    roots: RootCertStore,
    identity: Option<(&Path, &Path)>,
) -> io::Result<Arc<ClientConfig>> {
    let fail = |what: &Path, e: &dyn std::fmt::Display| {
        io::Error::other(format!("{}: {e}", what.display()))
    };
    let certificates = |path: &Path| {
        CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| fail(path, &e))
    };

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots);
    let config = match identity {
        Some((cert, key)) => builder
            .with_client_auth_cert(
                certificates(cert)?,
                PrivateKeyDer::from_pem_file(key).map_err(|e| fail(key, &e))?,
            )
            .map_err(|e| fail(cert, &e))?,
        None => builder.with_no_client_auth(),
    };

    Ok(Arc::new(config))
}

/// The socket of a client: over TCP, or from this machine through a file.
pub enum Socket {
    /// Over the network.
    Tcp(TcpStream),
    /// Through a socket file.
    #[cfg(unix)]
    Unix(UnixStream),
}

impl From<TcpStream> for Socket {
    fn from(stream: TcpStream) -> Self {
        Self::Tcp(stream)
    }
}

impl Read for &Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match *self {
            Socket::Tcp(stream) => (&*stream).read(buf),
            #[cfg(unix)]
            Socket::Unix(stream) => (&*stream).read(buf),
        }
    }
}

impl Write for &Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match *self {
            Socket::Tcp(stream) => (&*stream).write(buf),
            #[cfg(unix)]
            Socket::Unix(stream) => (&*stream).write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Socket {
    fn source(&mut self) -> &mut dyn Source {
        match self {
            Self::Tcp(stream) => stream,
            #[cfg(unix)]
            Self::Unix(stream) => stream,
        }
    }
}

/// Where a server waits for clients.
pub enum Listener {
    /// On an address.
    Tcp(TcpListener),
    /// With the path it is bound to.
    #[cfg(unix)]
    Unix(UnixListener, std::path::PathBuf),
}

impl From<TcpListener> for Listener {
    fn from(listener: TcpListener) -> Self {
        Self::Tcp(listener)
    }
}

impl Listener {
    /// The next client, and where it is if it came over the network.
    pub fn accept(&self) -> io::Result<(Socket, Option<SocketAddr>)> {
        match self {
            Self::Tcp(listener) => {
                let (stream, addr) = listener.accept()?;
                Ok((Socket::Tcp(stream), Some(addr)))
            }
            #[cfg(unix)]
            Self::Unix(listener, _) => {
                let (stream, _) = listener.accept()?;
                Ok((Socket::Unix(stream), None))
            }
        }
    }

    /// Starts watching for clients.
    pub fn register(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        let source: &mut dyn Source = match self {
            Self::Tcp(listener) => listener,
            #[cfg(unix)]
            Self::Unix(listener, _) => listener,
        };
        source.register(registry, token, Interest::READABLE)
    }
}

/// A client socket, with or without TLS.
pub struct Transport {
    /// Shared with a thread while that writes to it.
    stream: Arc<Socket>,
    tls: Option<Box<ServerConnection>>,
}

impl Transport {
    /// Wraps a socket, with TLS if configured.
    pub fn new(stream: impl Into<Socket>, tls: Option<&Arc<ServerConfig>>) -> io::Result<Self> {
        let tls = tls
            .map(|config| ServerConnection::new(config.clone()).map(Box::new))
            .transpose()
            .map_err(io::Error::other)?;
        let stream = Arc::new(stream.into());
        Ok(Self { stream, tls })
    }

    /// Starts watching the socket.
    pub fn register(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        let interest = Interest::READABLE | Interest::WRITABLE;
        // It is watched from the start, before anyone shares it.
        let stream = Arc::get_mut(&mut self.stream)
            .ok_or_else(|| io::Error::other("the socket is in use"))?;
        stream.source().register(registry, token, interest)
    }

    /// The socket, for another thread to write to. Not with TLS, where what is
    /// written is made as it goes.
    pub(crate) fn share(&self) -> Option<Arc<Socket>> {
        self.tls.is_none().then(|| self.stream.clone())
    }

    /// Whether bytes are decrypted on the way, so that some may be left when the
    /// socket has no more.
    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Whether encrypted bytes are still waiting for the socket.
    pub fn has_pending(&self) -> bool {
        self.tls.as_ref().is_some_and(|tls| tls.wants_write())
    }

    /// Sends as much pending TLS data as the socket takes.
    pub fn pump(&mut self) -> io::Result<()> {
        let Some(tls) = &mut self.tls else {
            return Ok(());
        };

        while tls.wants_write() {
            match tls.write_tls(&mut &*self.stream) {
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }

        Ok(())
    }
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.tls.is_none() {
            return (&*self.stream).read(buf);
        }

        loop {
            // Also drives the handshake.
            self.pump()?;

            let Some(tls) = &mut self.tls else {
                return Ok(0);
            };

            // Decrypted data is drained before more is taken from the socket.
            match tls.reader().read(buf) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                other => return other,
            }

            if tls.read_tls(&mut &*self.stream)? == 0 {
                return Ok(0);
            }

            if let Err(e) = tls.process_new_packets() {
                // Tell the peer why before giving up.
                let _ = self.pump();
                return Err(io::Error::new(ErrorKind::InvalidData, e));
            }
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.tls.is_none() {
            return (&*self.stream).write(buf);
        }

        self.pump()?;

        let Some(tls) = &mut self.tls else {
            return Ok(0);
        };

        // Takes no more until the socket has caught up.
        if tls.wants_write() {
            return Err(ErrorKind::WouldBlock.into());
        }

        let n = tls.writer().write(buf)?;
        self.pump()?;

        if n == 0 {
            // Not ready for data until the handshake is done.
            return Err(ErrorKind::WouldBlock.into());
        }

        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.pump()
    }
}
