use std::fmt;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{Stream, StreamExt, TryStream, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Version};
use serde::Serialize;
use url::Url;

use crate::error::{Error, Kind};
use crate::response::Response;
use crate::{dns, pool, redirect};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Anything a request can be addressed to.
pub trait IntoUrl {
    fn into_url(self) -> Result<Url, Error>;
}
impl IntoUrl for Url {
    fn into_url(self) -> Result<Url, Error> {
        Ok(self)
    }
}
impl IntoUrl for &Url {
    fn into_url(self) -> Result<Url, Error> {
        Ok(self.clone())
    }
}
impl IntoUrl for &str {
    fn into_url(self) -> Result<Url, Error> {
        Url::parse(self).map_err(|e| Error::new(Kind::Builder, format!("builder error: {e}")))
    }
}
impl IntoUrl for &String {
    fn into_url(self) -> Result<Url, Error> {
        self.as_str().into_url()
    }
}
impl IntoUrl for String {
    fn into_url(self) -> Result<Url, Error> {
        self.as_str().into_url()
    }
}

#[derive(Debug, Default)]
struct Config {
    timeout: Option<Duration>,
    headers: HeaderMap,
}

#[derive(Debug, Default)]
pub struct ClientBuilder {
    config: Config,
}

impl ClientBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn build(self) -> Result<Client, Error> {
        Ok(Client {
            config: Arc::new(self.config),
        })
    }
    /// The whole-request limit. The page enforces it.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.timeout = Some(timeout);
        self
    }
    pub fn default_headers(mut self, headers: HeaderMap) -> Self {
        self.config.headers = headers;
        self
    }
    pub fn user_agent<V>(mut self, value: V) -> Self
    where
        HeaderValue: TryFrom<V>,
    {
        if let Ok(value) = HeaderValue::try_from(value) {
            self.config.headers.insert(http::header::USER_AGENT, value);
        }
        self
    }
    // The settings below shape connections, which a page cannot do. Accepted, not used.
    pub fn connect_timeout(self, _timeout: Duration) -> Self {
        self
    }
    pub fn read_timeout(self, _timeout: Duration) -> Self {
        self
    }
    pub fn pool_idle_timeout<D: Into<Option<Duration>>>(self, _timeout: D) -> Self {
        self
    }
    pub fn pool_max_idle_per_host(self, _max: usize) -> Self {
        self
    }
    pub fn redirect(self, _policy: redirect::Policy) -> Self {
        self
    }
    pub fn dns_resolver<R: dns::Resolve + 'static>(self, _resolver: Arc<R>) -> Self {
        self
    }
    pub fn resolve(self, _domain: &str, _addr: SocketAddr) -> Self {
        self
    }
    pub fn https_only(self, _enabled: bool) -> Self {
        self
    }
    pub fn http1_only(self) -> Self {
        self
    }
    pub fn no_proxy(self) -> Self {
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct Client {
    config: Arc<Config>,
}

impl Client {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }
    pub fn request<U: IntoUrl>(&self, method: Method, url: U) -> RequestBuilder {
        RequestBuilder {
            method,
            url: url.into_url(),
            headers: self.config.headers.clone(),
            body: None,
            timeout: self.config.timeout,
        }
    }
    pub fn get<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::GET, url)
    }
    pub fn post<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::POST, url)
    }
    pub fn put<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::PUT, url)
    }
    pub fn patch<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::PATCH, url)
    }
    pub fn delete<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::DELETE, url)
    }
    pub fn head<U: IntoUrl>(&self, url: U) -> RequestBuilder {
        self.request(Method::HEAD, url)
    }
}

enum Inner {
    Bytes(Bytes),
    Stream(Pin<Box<dyn Stream<Item = Result<Bytes, BoxError>> + Send>>),
}

/// A request body: bytes, or a stream that is read to its end before the request goes out.
/// The host interface takes one buffer, so an upload is held in memory while it is sent.
pub struct Body(Inner);

impl Body {
    pub fn wrap_stream<S>(stream: S) -> Body
    where
        S: TryStream + Send + 'static,
        S::Error: Into<BoxError>,
        Bytes: From<S::Ok>,
    {
        let mapped = stream
            .map_ok(Bytes::from)
            .map_err(|e| -> BoxError { e.into() });
        Body(Inner::Stream(Box::pin(mapped)))
    }
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match &self.0 {
            Inner::Bytes(bytes) => Some(bytes),
            Inner::Stream(_) => None,
        }
    }
    async fn collect(self) -> Result<Bytes, Error> {
        match self.0 {
            Inner::Bytes(bytes) => Ok(bytes),
            Inner::Stream(mut stream) => {
                let mut all = Vec::new();
                while let Some(part) = stream.next().await {
                    let part = part
                        .map_err(|e| Error::new(Kind::Body, format!("request body error: {e}")))?;
                    all.extend_from_slice(&part);
                }
                Ok(Bytes::from(all))
            }
        }
    }
}

impl fmt::Debug for Body {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Body")
    }
}
impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Body(Inner::Bytes(bytes))
    }
}
impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Body(Inner::Bytes(Bytes::from(bytes)))
    }
}
impl From<String> for Body {
    fn from(text: String) -> Self {
        Body(Inner::Bytes(Bytes::from(text)))
    }
}
impl From<&'static str> for Body {
    fn from(text: &'static str) -> Self {
        Body(Inner::Bytes(Bytes::from_static(text.as_bytes())))
    }
}
impl From<&'static [u8]> for Body {
    fn from(bytes: &'static [u8]) -> Self {
        Body(Inner::Bytes(Bytes::from_static(bytes)))
    }
}

#[derive(Debug)]
pub struct RequestBuilder {
    method: Method,
    url: Result<Url, Error>,
    headers: HeaderMap,
    body: Option<Body>,
    timeout: Option<Duration>,
}

#[derive(Serialize)]
struct Head<'a> {
    method: &'a str,
    url: &'a str,
    headers: Vec<(&'a str, String)>,
    timeout_ms: Option<u64>,
}

impl RequestBuilder {
    fn fail(mut self, message: String) -> Self {
        if self.url.is_ok() {
            self.url = Err(Error::new(Kind::Builder, message));
        }
        self
    }

    pub fn header<K, V>(mut self, key: K, value: V) -> Self
    where
        HeaderName: TryFrom<K>,
        <HeaderName as TryFrom<K>>::Error: Into<http::Error>,
        HeaderValue: TryFrom<V>,
        <HeaderValue as TryFrom<V>>::Error: Into<http::Error>,
    {
        let name = match HeaderName::try_from(key) {
            Ok(name) => name,
            Err(error) => {
                let error: http::Error = error.into();
                return self.fail(format!("builder error: {error}"));
            }
        };
        match HeaderValue::try_from(value) {
            Ok(value) => {
                self.headers.append(name, value);
                self
            }
            Err(error) => {
                let error: http::Error = error.into();
                self.fail(format!("builder error: {error}"))
            }
        }
    }

    pub fn headers(mut self, headers: HeaderMap) -> Self {
        for (name, value) in &headers {
            self.headers.insert(name.clone(), value.clone());
        }
        self
    }

    pub fn bearer_auth<T: fmt::Display>(self, token: T) -> Self {
        self.header(http::header::AUTHORIZATION, format!("Bearer {token}"))
    }

    pub fn body<T: Into<Body>>(mut self, body: T) -> Self {
        self.body = Some(body.into());
        self
    }

    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(bytes) => {
                self.headers
                    .entry(http::header::CONTENT_TYPE)
                    .or_insert(HeaderValue::from_static("application/json"));
                self.body = Some(bytes.into());
                self
            }
            Err(error) => self.fail(format!("builder error: {error}")),
        }
    }

    pub fn query<T: Serialize + ?Sized>(mut self, query: &T) -> Self {
        let encoded = match serde_urlencoded::to_string(query) {
            Ok(encoded) => encoded,
            Err(error) => return self.fail(format!("builder error: {error}")),
        };
        if let (Ok(url), false) = (&mut self.url, encoded.is_empty()) {
            let joined = match url.query() {
                Some(old) if !old.is_empty() => format!("{old}&{encoded}"),
                _ => encoded,
            };
            url.set_query(Some(&joined));
        }
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The page picks the HTTP version.
    pub fn version(self, _version: Version) -> Self {
        self
    }

    pub async fn send(self) -> Result<Response, Error> {
        let url = self.url?;
        let body = match self.body {
            Some(body) => body.collect().await.map_err(|e| e.at(&url))?,
            None => Bytes::new(),
        };
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        let head = Head {
            method: self.method.as_str(),
            url: url.as_str(),
            headers,
            timeout_ms: self.timeout.map(|t| t.as_millis() as u64),
        };
        let head = serde_json::to_vec(&head)
            .map_err(|e| Error::new(Kind::Builder, format!("builder error: {e}")))?;
        let answer = pool::run(head, body).await.map_err(|e| e.at(&url))?;
        Response::open(answer, &url)
    }
}
