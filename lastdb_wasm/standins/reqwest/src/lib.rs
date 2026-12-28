//! A stand-in for `reqwest` on a target with no sockets.
//!
//! It keeps the part of the API that LastDB calls. `send` hands the request to the host
//! page through four imported functions (`host`), and the page answers. The call to the
//! page blocks, so it is made on a thread kept for requests (`pool`): several run at once,
//! and none holds one of the node's own workers.
//! Timeouts are passed to the page. Redirect and DNS settings are accepted and not used:
//! a page cannot control either.

mod client;
mod error;
mod host;
mod pool;
mod response;

pub use bytes::Bytes;
pub use client::{Body, Client, ClientBuilder, IntoUrl, RequestBuilder};
pub use error::Error;
pub use http::{header, HeaderMap, Method, StatusCode, Version};
pub use response::Response;
pub use url::Url;

pub type Result<T> = std::result::Result<T, Error>;

pub mod redirect {
    /// Accepted and not used: the page's `fetch` decides about redirects.
    #[derive(Debug, Clone)]
    pub struct Policy(());
    impl Policy {
        pub fn none() -> Self {
            Self(())
        }
        pub fn limited(_max: usize) -> Self {
            Self(())
        }
    }
}

pub mod dns {
    use std::future::Future;
    use std::net::SocketAddr;
    use std::pin::Pin;

    /// A host name to resolve. Never made here: the browser resolves names itself.
    #[derive(Debug, Clone)]
    pub struct Name(String);
    impl Name {
        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    pub type Addrs = Box<dyn Iterator<Item = SocketAddr> + Send>;
    pub type Resolving = Pin<
        Box<
            dyn Future<
                    Output = std::result::Result<Addrs, Box<dyn std::error::Error + Send + Sync>>,
                > + Send,
        >,
    >;

    /// LastDB installs one of these to refuse private addresses. In a browser the page's
    /// own network rules do that job, so the resolver is accepted and never called.
    pub trait Resolve: Send + Sync {
        fn resolve(&self, name: Name) -> Resolving;
    }
}
