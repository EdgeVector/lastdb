//! Mailbox objects on the embedded node: contact addresses, seal, open, put, get.
//!
//! The sharing app owns the invitation protocol: which purposes it signs, the slot counter,
//! the read cursor. The node holds the key, so it computes the pairwise contact address,
//! signs each statement with the node key, seals it to the other contact, and opens what was
//! sealed to it. It never hands out the node's private key. Signing and sealing are the lines of the app API
//! (`crate::mailbox::statement`).
//!
//! Transport: `m/<address>` objects are write-once. A loopback development relay stores
//! them at `PUT|GET <relay>/m/<address>`. Nodes enrolled on LastDB Cloud use its
//! mailbox client. No credential is sent to a caller-supplied relay.

use std::time::Duration;

use encrypted_mailbox::{Hex32, Millis, ObjectAddress, ObjectHeader, ObjectKind, OBJECT_VERSION};
use lastdb_api::AnyJson;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::Node;
use crate::host::Host;
use crate::mailbox::{self, statement, MailboxClient, MailboxError};
use crate::profile::endpoints::{mailbox_origin_for, Environment};

/// The domain of the pairwise contact address (version 1 of the mailbox invite address).
const CONTACT_DOMAIN: &[u8] = b"lastdb-invite-contact-v1";
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);

/// This node's mailbox identity.
pub struct MailboxIdentity {
    /// Ed25519 node key, lowercase hex.
    pub node_key: String,
    /// X25519 (Montgomery form of the node key), lowercase hex: what a sender seals to.
    pub encryption_key: String,
}

/// A mailbox object this node opened and verified.
pub struct OpenedMailbox {
    /// The node key that signed the statement, lowercase hex.
    pub signer: String,
    pub purpose: String,
    pub payload_json: String,
    /// The address in the sealed header, lowercase hex.
    pub address: String,
}

impl Node {
    /// This node's node key and mailbox encryption key.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn mailbox_identity(&self) -> Result<MailboxIdentity, String> {
        self.with_host(|host| {
            let key = signing_key(host);
            let verifying = key.verifying_key();
            Ok(MailboxIdentity {
                node_key: app_identity_crypto::hex_lower(verifying.as_bytes()),
                encryption_key: app_identity_crypto::hex_lower(
                    &verifying.to_montgomery().to_bytes(),
                ),
            })
        })
    }

    /// `addr(slot)` between this node and `contact_node_key`:
    /// `SHA-256("lastdb-invite-contact-v1" ‖ 0x00 ‖ X25519(self, contact) ‖ u64_be(slot))`.
    /// Both contacts compute the same address.
    ///
    /// # Errors
    ///
    /// The contact key is not an Ed25519 node key, or the shared secret is all zeros.
    pub fn contact_address(&self, contact_node_key: &str, slot: u64) -> Result<String, String> {
        self.with_host(|host| {
            let contact = montgomery(contact_node_key)?;
            let scalar = Zeroizing::new(signing_key(host).to_scalar_bytes());
            let secret = x25519_dalek::StaticSecret::from(*scalar);
            let shared = secret.diffie_hellman(&x25519_dalek::PublicKey::from(contact));
            if !shared.was_contributory() {
                return Err("the contact's key gives an all-zero shared secret".into());
            }
            let mut digest = Sha256::new();
            digest.update(CONTACT_DOMAIN);
            digest.update([0u8]);
            digest.update(shared.as_bytes());
            digest.update(slot.to_be_bytes());
            Ok(app_identity_crypto::hex_lower(&digest.finalize()))
        })
    }

    /// Sign `payload_json` as `purpose` for `app` with the node key, and seal it to
    /// `recipient_node_key` at `address`. Returns the object bytes. Keep them: sealing
    /// again makes different bytes, and a retry uploads the saved bytes.
    ///
    /// # Errors
    ///
    /// A key, the address, the purpose or the payload is invalid, or the object is over
    /// its cap.
    pub fn mailbox_seal(
        &self,
        app: &str,
        purpose: &str,
        payload_json: &str,
        recipient_node_key: &str,
        address: &str,
    ) -> Result<Vec<u8>, String> {
        let payload: AnyJson = serde_json::from_str(payload_json)
            .map_err(|_| "the payload is a JSON value".to_owned())?;
        let recipient = Hex32::from_bytes(montgomery(recipient_node_key)?);
        let address = ObjectAddress::parse(address).map_err(|_| "invalid mailbox address")?;
        self.with_host(|host| {
            let signed = statement::sign(&signing_key(host), app, purpose, &payload)
                .map_err(|error| error.to_string())?;
            let header = ObjectHeader {
                version: OBJECT_VERSION,
                kind: ObjectKind::Mailbox,
                address,
                issued_at_ms: Millis::from_u64(fold_db::clock::unix_millis()),
            };
            statement::seal(app, &header, &signed, &recipient).map_err(|error| error.to_string())
        })
    }

    /// Open an object sealed to this node for `app`, and verify the statement inside.
    ///
    /// # Errors
    ///
    /// The object is not sealed to this node, belongs to another app, or its statement
    /// does not verify.
    pub fn mailbox_open(&self, app: &str, object: &[u8]) -> Result<OpenedMailbox, String> {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        self.with_host(|host| {
            let scalar = Zeroizing::new(signing_key(host).to_scalar_bytes());
            let (header, text) =
                statement::open(app, object, &scalar).map_err(|error| error.to_string())?;
            let signed = Zeroizing::new(
                STANDARD
                    .decode(text)
                    .map_err(|_| "invalid app mailbox envelope".to_owned())?,
            );
            let purpose = statement::purpose_of(&signed).map_err(|error| error.to_string())?;
            let (signer, payload) =
                statement::verify(&signed, app, &purpose).map_err(|error| error.to_string())?;
            Ok(OpenedMailbox {
                signer,
                purpose,
                payload_json: payload.to_string(),
                address: header.address.hex(),
            })
        })
    }

    /// Store `object` at the address in its header. Write-once: the same bytes again
    /// succeed; other bytes at that address are refused with `already_exists`.
    ///
    /// # Errors
    ///
    /// The address holds other bytes, transport failed or no development mailbox is available.
    pub fn mailbox_put(&self, object: &[u8]) -> Result<(), String> {
        let sealed =
            encrypted_mailbox::split_object(object).map_err(|_| "invalid mailbox object")?;
        if sealed.header.kind != ObjectKind::Mailbox
            || object.len() > ObjectKind::Mailbox.max_bytes()
        {
            return Err("invalid mailbox object".into());
        }
        let url = match self.with_host(|host| transport(host))? {
            Transport::Loopback(base) => format!("{base}/m/{}", sealed.header.address.hex()),
            Transport::Cloud(_, client) => {
                return self
                    .runtime()
                    .block_on(client.upload(object))
                    .map(|_| ())
                    .map_err(|error| match error {
                        MailboxError::WriteOnce => "already_exists".to_owned(),
                        other => other.to_string(),
                    });
            }
        };
        let body = object.to_vec();
        self.runtime().block_on(async move {
            let response = client()?
                .put(url)
                .body(body)
                .send()
                .await
                .map_err(|_| "mailbox transport failed".to_owned())?;
            match response.status().as_u16() {
                200 | 201 | 204 => Ok(()),
                409 | 412 => Err("already_exists".to_owned()),
                code => Err(format!("mailbox request failed: {code}")),
            }
        })
    }

    /// Sponsor one encrypted reply at a fixed address. Only the hash is registered.
    ///
    /// # Errors
    ///
    /// Requires an enrolled paid sender on LastDB Cloud, a fresh voucher and a valid expiry.
    pub fn mailbox_register_voucher(
        &self,
        address: &str,
        voucher: &str,
        ends_at_ms: u64,
    ) -> Result<(), String> {
        use encrypted_mailbox::{voucher_hash, Voucher};
        use lastdb_cloud_api::mailbox::MailboxVoucherRequest;
        let Transport::Cloud(_, client) = self.with_host(|host| transport(host))? else {
            return Err("vouchers require the LastDB Cloud mailbox".into());
        };
        let secret = Voucher::from_hex(voucher).map_err(|_| "invalid mailbox voucher")?;
        let request = MailboxVoucherRequest {
            voucher_hash: app_identity_crypto::hex_lower(&voucher_hash(&secret)),
            address: address.to_owned(),
            ends_at_ms,
        };
        let receipt = self
            .runtime()
            .block_on(client.register_voucher(&request, fold_db::clock::unix_millis()))
            .map_err(|error| error.to_string())?;
        if receipt.address != request.address
            || receipt.voucher_hash != request.voucher_hash
            || receipt.ends_at_ms != request.ends_at_ms
        {
            return Err("mailbox voucher confirmation mismatch".into());
        }
        Ok(())
    }

    /// Send a sealed reply using only the sender's voucher for upload authorization.
    ///
    /// # Errors
    ///
    /// Requires a home enrolled on LastDB Cloud and an unexpired voucher for this object.
    pub fn mailbox_put_with_voucher(&self, object: &[u8], voucher: &str) -> Result<(), String> {
        let Transport::Cloud(env, _) = self.with_host(|host| transport(host))? else {
            return Err("vouchers require the LastDB Cloud mailbox".into());
        };
        self.runtime()
            .block_on(mailbox::voucher_upload(env, voucher, object))
            .map(|_| ())
            .map_err(|error| match error {
                MailboxError::WriteOnce => "already_exists".to_owned(),
                other => other.to_string(),
            })
    }

    /// The object at `address`, or none.
    ///
    /// # Errors
    ///
    /// The address is invalid, transport failed or no development mailbox is available.
    pub fn mailbox_get(&self, address: &str) -> Result<Option<Vec<u8>>, String> {
        let address = ObjectAddress::parse(address).map_err(|_| "invalid mailbox address")?;
        let url = match self.with_host(|host| transport(host))? {
            Transport::Loopback(base) => format!("{base}/m/{}", address.hex()),
            Transport::Cloud(_, client) => {
                return self
                    .runtime()
                    .block_on(client.fetch(ObjectKind::Mailbox, &address))
                    .map_err(|error| error.to_string());
            }
        };
        self.runtime().block_on(async move {
            let response = client()?
                .get(url)
                .send()
                .await
                .map_err(|_| "mailbox transport failed".to_owned())?;
            match response.status().as_u16() {
                200 => {}
                404 => return Ok(None),
                code => return Err(format!("mailbox request failed: {code}")),
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|_| "mailbox transport failed".to_owned())?;
            if bytes.len() > ObjectKind::Mailbox.max_bytes() {
                return Err("mailbox object exceeds its size cap".into());
            }
            Ok(Some(bytes.to_vec()))
        })
    }
}

fn signing_key(host: &Host) -> app_identity_crypto::SigningKey {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    statement::signing_key(&seed)
}

/// The X25519 key of an Ed25519 node key (lowercase hex).
fn montgomery(node_key: &str) -> Result<[u8; 32], String> {
    let bytes = Hex32::from_hex(node_key)
        .map_err(|_| "a node key is 64 lowercase hex characters".to_owned())?;
    let verifying = app_identity_crypto::VerifyingKey::from_bytes(bytes.as_bytes())
        .map_err(|_| "the node key is not an Ed25519 key".to_owned())?;
    Ok(verifying.to_montgomery().to_bytes())
}

enum Transport {
    Loopback(String),
    Cloud(Environment, MailboxClient),
}

fn transport(host: &Host) -> Result<Transport, String> {
    if !mailbox::enabled_for_home(&host.home) {
        return Err("mailbox disabled".into());
    }
    // A Direct Sync home keeps no relay override. Its mailbox is that of the LastDB Cloud it
    // registered with, as for the relay a share link names.
    let relay = match &host.relay_url_override {
        Some(url) => url.clone(),
        None if host.direct_r2 => crate::cloud::load_verified_cloud_credentials(&host.home)?
            .map(|saved| saved.api_url.trim_end_matches('/').to_owned())
            .ok_or("connect this node to LastDB Cloud first")?,
        None => return Err("no explicit relay".into()),
    };
    let relay = relay.as_str();
    if crate::cloud::is_loopback_http_url(relay) {
        return Ok(Transport::Loopback(relay.trim_end_matches('/').to_owned()));
    }
    let env = super::enrollment::cloud_environment(Some(relay))
        .filter(|env| !mailbox_origin_for(*env).is_empty())
        .ok_or("open the node with a LastDB Cloud relay that has a mailbox origin")?;
    let saved = crate::cloud::load_verified_cloud_credentials(&host.home)?
        .ok_or("connect this node to LastDB Cloud first")?;
    if saved.env != env
        || !saved.connection.as_ref().is_some_and(|c| {
            c.account_id.as_str() == host.user_hash && c.environment == env.as_str()
        })
    {
        return Err("mailbox identity mismatch".into());
    }
    MailboxClient::connect(env, &saved.api_key)
        .map(|client| Transport::Cloud(env, client))
        .map_err(|e| e.to_string())
}

fn client() -> Result<reqwest::Client, String> {
    // trace-egress: public — loopback relay only; sealed objects carry no keys in headers.
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| format!("mailbox http client: {error}"))
}
