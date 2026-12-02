//! Presigned URL, header, and DNS-rebinding guards delegated to [`relay_transfer`] and
//! [`relay_protocol::presigned`].

pub(in crate::log_sync) use relay_transfer::{
    dns_resolver, presigned_headers, validate_presigned_url,
};
