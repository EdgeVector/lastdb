use bytes::Bytes;
use futures_util::stream::Stream;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Version};
use serde::de::DeserializeOwned;
use url::Url;

use crate::error::{Error, Kind};
use crate::pool::Answer;

const CHUNK: usize = 64 * 1024;

/// An answer the page has given whole.
#[derive(Debug)]
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
    body: Bytes,
    at: usize,
}

#[derive(serde::Deserialize)]
struct Head {
    status: u16,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    headers: Vec<(String, String)>,
}

impl Response {
    pub(crate) fn open(answer: Answer, asked: &Url) -> Result<Self, Error> {
        let bad = |what: &str| {
            Error::new(Kind::Decode, format!("the page's answer has a bad {what}")).at(asked)
        };
        let head: Head = serde_json::from_slice(&answer.head).map_err(|_| bad("head"))?;
        let mut headers = HeaderMap::new();
        for (name, value) in &head.headers {
            if let (Ok(name), Ok(value)) = (
                HeaderName::try_from(name.as_str()),
                HeaderValue::try_from(value.as_str()),
            ) {
                headers.append(name, value);
            }
        }
        let status = StatusCode::from_u16(head.status).map_err(|_| bad("status"))?;
        let url = head
            .url
            .as_deref()
            .and_then(|u| Url::parse(u).ok())
            .unwrap_or_else(|| asked.clone());
        Ok(Self {
            status,
            headers,
            url,
            body: Bytes::from(answer.body),
            at: 0,
        })
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }
    pub fn url(&self) -> &Url {
        &self.url
    }
    pub fn version(&self) -> Version {
        Version::HTTP_11
    }
    pub fn content_length(&self) -> Option<u64> {
        self.headers
            .get(http::header::CONTENT_LENGTH)?
            .to_str()
            .ok()?
            .parse()
            .ok()
    }

    /// The next part of the body, or `None` at the end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        if self.at >= self.body.len() {
            return Ok(None);
        }
        let end = (self.at + CHUNK).min(self.body.len());
        let part = self.body.slice(self.at..end);
        self.at = end;
        Ok(Some(part))
    }

    pub async fn bytes(self) -> Result<Bytes, Error> {
        Ok(self.body.slice(self.at..))
    }

    pub async fn text(self) -> Result<String, Error> {
        let bytes = self.bytes().await?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    pub async fn json<T: DeserializeOwned>(self) -> Result<T, Error> {
        let url = self.url.clone();
        let bytes = self.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::new(Kind::Decode, format!("error decoding response body: {e}")).at(&url)
        })
    }

    pub fn bytes_stream(self) -> impl Stream<Item = Result<Bytes, Error>> + Send + Unpin {
        Box::pin(futures_util::stream::unfold(
            self,
            |mut response| async move {
                match response.chunk().await {
                    Ok(Some(part)) => Some((Ok(part), response)),
                    Ok(None) => None,
                    Err(error) => Some((Err(error), response)),
                }
            },
        ))
    }

    pub fn error_for_status(self) -> Result<Self, Error> {
        match self.error_for_status_ref() {
            Ok(_) => Ok(self),
            Err(error) => Err(error),
        }
    }

    pub fn error_for_status_ref(&self) -> Result<&Self, Error> {
        if self.status.is_client_error() || self.status.is_server_error() {
            let mut error =
                Error::new(Kind::Status, format!("HTTP status error ({})", self.status))
                    .at(&self.url);
            error.status = Some(self.status);
            return Err(error);
        }
        Ok(self)
    }
}
