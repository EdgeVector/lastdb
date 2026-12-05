// Demo-only spike-v0 cryptography. This is not the production gossip wire format.
import {
  createCipheriv, createDecipheriv, createHash, createPublicKey, diffieHellman,
  generateKeyPairSync, hkdfSync, randomBytes, sign as nodeSign, verify as nodeVerify,
} from 'node:crypto';

const SIGN_DOMAIN = 'lastdb-gossip-spike-v0/sign\0';
const BOX_DOMAIN = 'lastdb-gossip-spike-v0/box\0';
const MAX_PLAINTEXT_BYTES = 64 * 1024;

/** Deterministic sorted-key JSON for demo values; numeric counters are safe integers. */
export function canonical(value) {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new Error('invalid demo number');
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object'
      && [Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    return `{${Object.keys(value).sort().map(
      (key) => `${JSON.stringify(key)}:${canonical(value[key])}`,
    ).join(',')}}`;
  }
  throw new Error('invalid demo JSON value');
}

function publicDer(key) {
  return key.export({ type: 'spki', format: 'der' }).toString('base64');
}

function publicKey(encoded, type) {
  if (typeof encoded !== 'string') throw new Error('missing demo public key');
  const der = Buffer.from(encoded, 'base64');
  if (der.toString('base64') !== encoded) throw new Error('invalid demo public key');
  const key = createPublicKey({ key: der, type: 'spki', format: 'der' });
  if (key.asymmetricKeyType !== type) throw new Error('wrong demo public key type');
  return key;
}

/** Fresh in-memory keys. Public fields are base64 SPKI DER; private fields never leave memory. */
export function identity(name) {
  const signing = generateKeyPairSync('ed25519');
  const boxing = generateKeyPairSync('x25519');
  const signPublic = publicDer(signing.publicKey);
  return {
    name,
    id: createHash('sha256').update(Buffer.from(signPublic, 'base64')).digest('hex'),
    signPrivate: signing.privateKey,
    signPublic,
    boxPrivate: boxing.privateKey,
    boxPublic: publicDer(boxing.publicKey),
  };
}

/** Sign an exact demo JSON body under a domain separate from production statements. */
export function sign(body, signer) {
  const message = Buffer.from(SIGN_DOMAIN + canonical(body));
  const signature = nodeSign(null, message, signer.signPrivate).toString('base64url');
  return { body, signature };
}

/** Verify the full signed body, returning it only after strict signature validation. */
export function verify(envelope, signerPublic) {
  if (!envelope || Object.keys(envelope).sort().join(',') !== 'body,signature') {
    throw new Error('invalid demo signature envelope');
  }
  const signature = decode(envelope.signature);
  if (signature.length !== 64 || !nodeVerify(null,
    Buffer.from(SIGN_DOMAIN + canonical(envelope.body)),
    publicKey(signerPublic, 'ed25519'), signature)) {
    throw new Error('invalid demo signature');
  }
  return envelope.body;
}

function decode(value) {
  if (typeof value !== 'string' || value.length > MAX_PLAINTEXT_BYTES * 2) {
    throw new Error('invalid demo binary value');
  }
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.toString('base64url') !== value) throw new Error('invalid demo binary encoding');
  return bytes;
}

function boxKey(secret, remote, aad) {
  const shared = diffieHellman({ privateKey: secret, publicKey: remote });
  if (shared.every((byte) => byte === 0)) throw new Error('invalid demo shared secret');
  return Buffer.from(hkdfSync('sha256', shared, Buffer.from(BOX_DOMAIN),
    Buffer.from(canonical(aad)), 32));
}

/** Seal a bounded value to one recipient using fresh X25519, HKDF and AES-GCM. */
export function seal(value, recipient, aad) {
  const plaintext = Buffer.from(canonical(value));
  if (plaintext.length > MAX_PLAINTEXT_BYTES) throw new Error('demo plaintext too large');
  const ephemeral = generateKeyPairSync('x25519');
  const key = boxKey(ephemeral.privateKey, publicKey(recipient.boxPublic, 'x25519'), aad);
  const nonce = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, nonce);
  cipher.setAAD(Buffer.from(BOX_DOMAIN + canonical(aad)));
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  key.fill(0);
  return {
    version: 'spike-v0', ephemeral: publicDer(ephemeral.publicKey),
    nonce: nonce.toString('base64url'), ciphertext: ciphertext.toString('base64url'),
    tag: cipher.getAuthTag().toString('base64url'),
  };
}

/** Validate opaque wire framing without decrypting or interpreting a contact. */
export function checkSealed(envelope) {
  if (!envelope || envelope.version !== 'spike-v0'
      || Object.keys(envelope).sort().join(',') !== 'ciphertext,ephemeral,nonce,tag,version') {
    throw new Error('invalid demo sealed envelope');
  }
  const nonce = decode(envelope.nonce);
  const tag = decode(envelope.tag);
  const ciphertext = decode(envelope.ciphertext);
  if (nonce.length !== 12 || tag.length !== 16 || ciphertext.length > MAX_PLAINTEXT_BYTES) {
    throw new Error('invalid demo sealed bounds');
  }
  const ephemeral = publicKey(envelope.ephemeral, 'x25519');
  return { nonce, tag, ciphertext, ephemeral };
}

/** Open only the exact recipient/scope-bound demo envelope, failing closed on any mismatch. */
export function open(envelope, recipient, aad) {
  const { nonce, tag, ciphertext, ephemeral } = checkSealed(envelope);
  const key = boxKey(recipient.boxPrivate, ephemeral, aad);
  try {
    const cipher = createDecipheriv('aes-256-gcm', key, nonce);
    cipher.setAAD(Buffer.from(BOX_DOMAIN + canonical(aad)));
    cipher.setAuthTag(tag);
    return JSON.parse(Buffer.concat([cipher.update(ciphertext), cipher.final()]).toString('utf8'));
  } finally {
    key.fill(0);
  }
}
