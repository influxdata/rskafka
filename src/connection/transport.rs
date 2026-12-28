use std::ops::DerefMut;
use std::pin::Pin;
#[cfg(feature = "transport-tls-no-provider")]
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

#[cfg(feature = "transport-tls-no-provider")]
use tokio_rustls::{TlsConnector, client::TlsStream};

mod sasl;
pub use sasl::{Credentials, OauthBearerCredentials, OauthCallback, SaslConfig};

#[cfg(feature = "transport-tls-no-provider")]
pub type TlsConfig = Option<Arc<rustls::ClientConfig>>;

#[cfg(not(feature = "transport-tls-no-provider"))]
#[allow(missing_copy_implementations)]
#[derive(Debug, Clone, Default)]
pub struct TlsConfig();

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    #[error("IO Error: {0}")]
    IO(#[from] std::io::Error),

    #[error("Invalid host-port string: {0}")]
    InvalidHostPort(String),

    #[error("Invalid port: {0}")]
    InvalidPort(#[from] std::num::ParseIntError),

    #[error("Connecting to broker timed out")]
    ConnectTimeout,

    #[cfg(feature = "transport-tls-no-provider")]
    #[error("Invalid Hostname: {0}")]
    BadHostname(#[from] rustls::pki_types::InvalidDnsNameError),

    #[cfg(feature = "transport-socks5")]
    #[error("Cannot establish SOCKS5 connection: {0}")]
    Socks5(#[from] async_socks5::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(feature = "transport-tls-no-provider")]
#[derive(Debug)]
pub enum Transport {
    Plain {
        inner: TcpStream,
    },

    Tls {
        inner: Pin<Box<TlsStream<TcpStream>>>,
    },
}

#[cfg(not(feature = "transport-tls-no-provider"))]
#[derive(Debug)]
pub enum Transport {
    Plain { inner: TcpStream },
}

impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_read(cx, buf),

            #[cfg(feature = "transport-tls-no-provider")]
            Self::Tls { inner } => inner.as_mut().poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_write(cx, buf),

            #[cfg(feature = "transport-tls-no-provider")]
            Self::Tls { inner } => inner.as_mut().poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_flush(cx),

            #[cfg(feature = "transport-tls-no-provider")]
            Self::Tls { inner } => inner.as_mut().poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.deref_mut() {
            Self::Plain { inner } => Pin::new(inner).poll_shutdown(cx),

            #[cfg(feature = "transport-tls-no-provider")]
            Self::Tls { inner } => inner.as_mut().poll_shutdown(cx),
        }
    }
}

/// A SOCKS5 proxy, with the username and password it requires (RFC 1929), if
/// any.
#[derive(Clone)]
#[cfg_attr(not(feature = "transport-socks5"), allow(dead_code))]
pub(crate) struct Socks5Proxy {
    pub(crate) addr: String,
    pub(crate) auth: Option<(String, String)>,
}

impl Transport {
    pub async fn connect(
        broker: &str,
        tls_config: TlsConfig,
        socks5_proxy: Option<Socks5Proxy>,
        timeout: Option<Duration>,
        tcp_nodelay: bool,
    ) -> Result<Self> {
        let tcp_stream = Self::connect_tcp(broker, socks5_proxy, timeout).await?;
        tcp_stream.set_nodelay(tcp_nodelay)?;
        Self::wrap_tls(tcp_stream, broker, tls_config).await
    }

    #[cfg(feature = "transport-socks5")]
    async fn connect_tcp(
        broker: &str,
        socks5_proxy: Option<Socks5Proxy>,
        timeout: Option<Duration>,
    ) -> Result<TcpStream> {
        use async_socks5::{Auth, connect};

        match socks5_proxy {
            Some(proxy) => {
                let mut stream = Self::connect_timeout(&proxy.addr, timeout).await?;

                let mut broker_iter = broker.split(':');
                let broker_host = broker_iter
                    .next()
                    .ok_or_else(|| Error::InvalidHostPort(broker.to_owned()))?;
                let broker_port: u16 = broker_iter
                    .next()
                    .ok_or_else(|| Error::InvalidHostPort(broker.to_owned()))?
                    .parse()?;

                let auth = proxy
                    .auth
                    .map(|(username, password)| Auth::new(username, password));
                connect(&mut stream, (broker_host, broker_port), auth).await?;

                Ok(stream)
            }
            None => Ok(Self::connect_timeout(broker, timeout).await?),
        }
    }

    async fn connect_timeout(host: &str, timeout: Option<Duration>) -> Result<TcpStream> {
        match timeout {
            Some(timeout) => Ok(tokio::time::timeout(timeout, TcpStream::connect(host))
                .await
                .map_err(|_| Error::ConnectTimeout)??),
            None => Ok(TcpStream::connect(host).await?),
        }
    }

    #[cfg(not(feature = "transport-socks5"))]
    async fn connect_tcp(
        broker: &str,
        _socks5_proxy: Option<Socks5Proxy>,
        timeout: Option<Duration>,
    ) -> Result<TcpStream> {
        Self::connect_timeout(broker, timeout).await
    }

    #[cfg(feature = "transport-tls-no-provider")]
    async fn wrap_tls(tcp_stream: TcpStream, broker: &str, tls_config: TlsConfig) -> Result<Self> {
        match tls_config {
            Some(config) => {
                // Strip port if any
                let host = broker
                    .split(':')
                    .next()
                    .ok_or_else(|| Error::InvalidHostPort(broker.to_owned()))?
                    .to_owned();
                let server_name = rustls::pki_types::ServerName::try_from(host)?;

                let connector = TlsConnector::from(config);
                let tls_stream = connector.connect(server_name, tcp_stream).await?;
                Ok(Self::Tls {
                    inner: Box::pin(tls_stream),
                })
            }
            None => Ok(Self::Plain { inner: tcp_stream }),
        }
    }

    #[cfg(not(feature = "transport-tls-no-provider"))]
    async fn wrap_tls(
        tcp_stream: TcpStream,
        _broker: &str,
        _tls_config: TlsConfig,
    ) -> Result<Self> {
        Ok(Self::Plain { inner: tcp_stream })
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn test_connect_sets_tcp_nodelay_as_configured() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();

        for tcp_nodelay in [false, true] {
            let transport =
                Transport::connect(&address, Default::default(), None, None, tcp_nodelay)
                    .await
                    .unwrap();
            let Transport::Plain { inner } = transport else {
                panic!("plain connection expected");
            };
            assert_eq!(inner.nodelay().unwrap(), tcp_nodelay);
        }
    }

    /// A SOCKS5 proxy for one connection that requires the username/password
    /// method (RFC 1929) with `username` and `password`. It answers a
    /// `CONNECT` with success and forwards nothing; the task returns whether
    /// it accepted the client.
    #[cfg(feature = "transport-socks5")]
    async fn socks5_proxy(
        username: &'static str,
        password: &'static str,
    ) -> (String, tokio::task::JoinHandle<bool>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let proxy = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut greeting = [0u8; 2];
            stream.read_exact(&mut greeting).await.unwrap();
            let mut methods = vec![0u8; usize::from(greeting[1])];
            stream.read_exact(&mut methods).await.unwrap();
            if !methods.contains(&2) {
                stream.write_all(&[5, 0xff]).await.ok();
                return false;
            }
            stream.write_all(&[5, 2]).await.unwrap();

            let mut header = [0u8; 2];
            stream.read_exact(&mut header).await.unwrap();
            let mut user = vec![0u8; usize::from(header[1])];
            stream.read_exact(&mut user).await.unwrap();
            let mut length = [0u8; 1];
            stream.read_exact(&mut length).await.unwrap();
            let mut pass = vec![0u8; usize::from(length[0])];
            stream.read_exact(&mut pass).await.unwrap();
            let accepted = user == username.as_bytes() && pass == password.as_bytes();
            stream.write_all(&[1, u8::from(!accepted)]).await.ok();
            if !accepted {
                return false;
            }

            // Version, command, reserved, address type, then the address.
            let mut request = [0u8; 4];
            stream.read_exact(&mut request).await.unwrap();
            let address_len = match request[3] {
                1 => 4,
                4 => 16,
                _ => usize::from(stream.read_u8().await.unwrap()),
            };
            let mut rest = vec![0u8; address_len + 2];
            stream.read_exact(&mut rest).await.unwrap();
            stream
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            true
        });
        (address, proxy)
    }

    #[cfg(feature = "transport-socks5")]
    #[tokio::test]
    async fn test_socks5_proxy_auth() {
        let credentials =
            |username: &str, password: &str| Some((username.to_owned(), password.to_owned()));
        for (auth, connects) in [
            (credentials("user", "secret"), true),
            (credentials("user", "wrong"), false),
            (None, false),
        ] {
            let (addr, proxy) = socks5_proxy("user", "secret").await;
            let socks5_proxy = Socks5Proxy {
                addr,
                auth: auth.clone(),
            };
            let transport = Transport::connect(
                "broker:9092",
                Default::default(),
                Some(socks5_proxy),
                None,
                false,
            )
            .await;
            assert_eq!(transport.is_ok(), connects, "{auth:?}");
            assert_eq!(proxy.await.unwrap(), connects, "{auth:?}");
        }
    }
}
