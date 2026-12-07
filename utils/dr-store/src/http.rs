//! How the store reaches a bucket: over hyper, with rustls from the process's own
//! crypto provider.
//!
//! `object_store` brings reqwest by default, which builds its own TLS stack and loads the
//! system's roots when a client is built - whatever the scheme it is for - refusing to
//! be built without any. Through feature unification that reached every binary linking
//! this crate. This is the stack the openapi REST client is on: hyper-util's client,
//! with a hyper-rustls connector over a [`rustls::ClientConfig`] built here, from the
//! provider the `fips` crate selects.
//!
//! The config is fixed when the client is built. The store is built per request, which
//! is what picks up roots that changed; a client held for longer would swap itself on a
//! watch of them, as the openapi client does.
//!
//! Not supported: a proxy. The client connects to the endpoint directly.

use http_body_util::BodyExt;
use hyper_util::{
    client::legacy::{connect::HttpConnector as Http, Client},
    rt::TokioExecutor,
};
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
    HttpRequestBody, HttpResponse, HttpResponseBody, HttpService,
};
use rustls::pki_types::{pem::PemObject, CertificateDer};
use snafu::{ResultExt, Snafu};
use std::{sync::Arc, time::Duration};

/// How long a connection takes to be made, before it is given up and retried.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a request takes to be answered, before it is given up and retried. Its body
/// is not included: that is read by whoever asked, at their own pace.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Why a store's CA cannot be trusted as given.
#[allow(missing_docs)]
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum CaError {
    #[snafu(display("it holds a PEM block that cannot be read: {source}"))]
    Pem {
        source: rustls::pki_types::pem::Error,
    },
    #[snafu(display("it holds no PEM certificate"))]
    NoCertificate,
    #[snafu(display("it holds a certificate that cannot be a root: {source}"))]
    Root { source: rustls::Error },
}

/// Builds the store's http client.
#[derive(Clone, Debug)]
pub(crate) struct Connector {
    tls: Arc<rustls::ClientConfig>,
}

impl Connector {
    /// Verifying a store against the system's roots, and `ca` - PEM, the CA of a store
    /// the system does not trust - besides.
    ///
    /// Having no system roots is not an error: a plain http store needs none, and an https
    /// one is refused when it is reached, with the reason. A `ca` that holds no certificate,
    /// or one that cannot be read, is.
    pub(crate) fn new(ca: Option<&str>) -> Result<Self, CaError> {
        let mut roots = rustls::RootCertStore::empty();
        let native = rustls_native_certs::load_native_certs();
        for error in &native.errors {
            tracing::warn!(%error, "Could not load a system trust root");
        }
        roots.add_parsable_certificates(native.certs);
        if let Some(ca) = ca {
            let certificates = CertificateDer::pem_slice_iter(ca.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .context(PemSnafu)?;
            if certificates.is_empty() {
                return NoCertificateSnafu.fail();
            }
            for certificate in certificates {
                roots.add(certificate).context(RootSnafu)?;
            }
        }
        Ok(Self::with_roots(roots))
    }

    fn with_roots(roots: rustls::RootCertStore) -> Self {
        let tls = rustls::ClientConfig::builder_with_provider(fips::provider())
            .with_safe_default_protocol_versions()
            // The provider is ours, and supports the default versions.
            .expect("the crypto provider supports the default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self { tls: Arc::new(tls) }
    }

    /// A client.
    pub(crate) fn client(&self) -> HttpClient {
        let mut http = Http::new();
        http.enforce_http(false);
        http.set_connect_timeout(Some(CONNECT_TIMEOUT));
        let https = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config((*self.tls).clone())
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .wrap_connector(http);
        HttpClient::new(Hyper(Client::builder(TokioExecutor::new()).build(https)))
    }
}

impl HttpConnector for Connector {
    /// The options are `object_store`'s for reqwest, which this is not: the timeouts
    /// are this module's, and plain http is allowed, as the store asks for.
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(self.client())
    }
}

/// A request, made.
#[derive(Debug)]
struct Hyper(Client<hyper_rustls::HttpsConnector<Http>, HttpRequestBody>);

#[async_trait::async_trait]
impl HttpService for Hyper {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let answer = tokio::time::timeout(REQUEST_TIMEOUT, self.0.request(request))
            .await
            .map_err(|elapsed| HttpError::new(HttpErrorKind::Timeout, elapsed))?
            .map_err(|error| HttpError::new(kind(&error), error))?;
        Ok(answer.map(|body| {
            HttpResponseBody::new(body.map_err(|error| HttpError::new(body_kind(&error), error)))
        }))
    }
}

/// What kind of failure a request is, which is what decides whether it is retried.
fn kind(error: &hyper_util::client::legacy::Error) -> HttpErrorKind {
    if error.is_connect() {
        return HttpErrorKind::Connect;
    }
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<hyper::Error>() {
            return body_kind(error);
        }
        if let Some(error) = error.downcast_ref::<std::io::Error>() {
            return io_kind(error);
        }
        source = error.source();
    }
    HttpErrorKind::Unknown
}

/// As [`kind`], for a failure once the request was answered.
fn body_kind(error: &hyper::Error) -> HttpErrorKind {
    if error.is_timeout() {
        HttpErrorKind::Timeout
    } else if error.is_closed() || error.is_incomplete_message() || error.is_body_write_aborted() {
        HttpErrorKind::Request
    } else {
        match std::error::Error::source(error).and_then(|e| e.downcast_ref::<std::io::Error>()) {
            Some(error) => io_kind(error),
            None => HttpErrorKind::Unknown,
        }
    }
}

fn io_kind(error: &std::io::Error) -> HttpErrorKind {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::TimedOut => HttpErrorKind::Timeout,
        ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::BrokenPipe
        | ErrorKind::UnexpectedEof => HttpErrorKind::Interrupted,
        _ => HttpErrorKind::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No roots at all - a container with no bundle - still builds a client, which is
    /// what a plain http store needs.
    #[tokio::test]
    async fn builds_without_roots() {
        let client = Connector::with_roots(rustls::RootCertStore::empty()).client();
        // Port 9 has nothing listening: a refused connection, not a panic.
        let request = http::Request::get("http://127.0.0.1:9/")
            .body(HttpRequestBody::empty())
            .unwrap();
        let error = client.execute(request).await.unwrap_err();
        assert_eq!(error.kind(), HttpErrorKind::Connect);
    }
}
