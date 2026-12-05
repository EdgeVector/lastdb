// Isolated loopback HTTP spike-v0 peers, not a production NAT traversal transport.
import { createHash } from 'node:crypto';
import { createServer } from 'node:http';
import { canonical, open, seal, sign, verify } from './crypto.mjs';

const MAX_BODY = 64 * 1024;
const hash = (value) => createHash('sha256').update(value).digest('hex');
const active = (until) => Number.isSafeInteger(until) && Date.now() < until;

async function bodyOf(request) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of request) {
    bytes += chunk.length;
    if (bytes > MAX_BODY) throw new Error('demo peer request too large');
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

function answer(response, code, value) {
  response.writeHead(code, { 'content-type': 'application/json', connection: 'close' });
  response.end(JSON.stringify(value));
}

/** One synthetic node with local authenticated demo grants and in-memory file cache. */
export class Peer {
  constructor({ identity, issuerPublic, lease, identities, boardUrl, archiveUrl,
    grantUntil, scope }) {
    this.identity = identity;
    this.id = identity.id;
    this.name = identity.name;
    this.issuerPublic = issuerPublic;
    this.lease = lease;
    this.identities = new Map([...identities].map(([id, known]) => [id, {
      id, name: known.name, signPublic: known.signPublic, boxPublic: known.boxPublic,
    }]));
    this.boardUrl = boardUrl;
    this.archiveUrl = archiveUrl ?? boardUrl;
    this.grantUntil = grantUntil;
    this.scope = scope;
    this.contacts = new Map();
    this.files = new Map();
    this.delayNextTo = new Map();
    this.pending = new Set();
    this.scheduled = new Set();
    this.failures = [];
    this.received = 0;
    this.forwarded = 0;
    this.expiryDrops = 0;
    this.expiredBeforeEnqueue = 0;
    this.expiredBeforeSend = 0;
    this.enqueued = 0;
    this.revision = 0;
    this.closed = false;
    this.leaseBody = verify(lease, issuerPublic);
    if (this.leaseBody.subject !== identity.id || this.leaseBody.scope !== scope
        || this.leaseBody.boxKeyHash !== hash(Buffer.from(identity.boxPublic, 'base64'))) {
      throw new Error('demo lease identity mismatch');
    }
  }

  /** Bind a separate ephemeral loopback-only peer port, never the LastDB owner socket. */
  async start() {
    this.server = createServer((request, response) => {
      this.handle(request).then(
        () => answer(response, 200, { ok: true }),
        () => answer(response, 403, { error: 'invalid demo peer message' }),
      );
    });
    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(0, '127.0.0.1', resolve);
    });
    this.endpoint = `http://127.0.0.1:${this.server.address().port}/gossip`;
    return this.endpoint;
  }

  eligible(id) {
    return this.identities.has(id) && active(this.grantUntil.get(id));
  }

  async request(path, payload, base = this.boardUrl) {
    const notAfterMs = Math.min(this.leaseBody.notAfterMs, Date.now() + 5000);
    if (!active(notAfterMs)) throw new Error('demo lease expired');
    const request = sign({ scope: this.scope, subject: this.identity.id, method: 'POST',
      path, payloadHash: hash(canonical(payload)), notAfterMs }, this.identity);
    const response = await fetch(base + path, { method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: canonical({ lease: this.lease, request, payload }),
      signal: AbortSignal.timeout(5000),
    });
    if (!response.ok) throw new Error(`demo board refused (${response.status})`);
    return response.json();
  }

  /** Publish a signed contact encrypted separately to each currently eligible demo recipient. */
  async advertise() {
    if (!this.eligible(this.identity.id)) throw new Error('demo advertiser expired');
    this.revision += 1;
    const notAfterMs = Math.min(this.grantUntil.get(this.identity.id),
      this.leaseBody.notAfterMs, Date.now() + 60_000);
    const contact = sign({ scope: this.scope, writer: this.identity.id,
      endpoint: this.endpoint, notAfterMs, revision: this.revision }, this.identity);
    const envelopes = [...this.identities.values()].filter((peer) => this.eligible(peer.id))
      .map((peer) => ({ recipient: peer.id, sealed: seal(contact, peer, {
        scope: this.scope, writer: this.identity.id, recipient: peer.id,
        notAfterMs, revision: this.revision,
      }) }));
    const card = sign({ scope: this.scope, writer: this.identity.id,
      revision: this.revision, notAfterMs, envelopes }, this.identity);
    return this.request('/cards/publish', card);
  }

  /** Read only our wrappers; verify both signatures and all expiry/scope bindings. */
  async discover() {
    const result = await this.request('/cards/read', {});
    for (const card of Array.isArray(result) ? result : result.cards) {
      const writer = this.identities.get(card?.body?.writer);
      if (!writer) throw new Error('unknown demo contact writer');
      const outer = verify(card, writer.signPublic);
      if (outer.scope !== this.scope || !active(outer.notAfterMs)
          || !this.eligible(writer.id)) continue;
      const wrapper = outer.envelopes.find((entry) => entry.recipient === this.identity.id);
      if (!wrapper) continue;
      const contact = verify(open(wrapper.sealed, this.identity, {
        scope: this.scope, writer: writer.id, recipient: this.identity.id,
        notAfterMs: outer.notAfterMs, revision: outer.revision,
      }), writer.signPublic);
      const endpoint = new URL(contact.endpoint);
      if (contact.scope !== this.scope || contact.writer !== writer.id
          || contact.notAfterMs !== outer.notAfterMs || contact.revision !== outer.revision
          || endpoint.protocol !== 'http:' || endpoint.hostname !== '127.0.0.1'
          || endpoint.pathname !== '/gossip' || endpoint.username || endpoint.password
          || endpoint.search || endpoint.hash) throw new Error('invalid demo contact');
      const previous = this.contacts.get(writer.id);
      if (!previous || contact.revision > previous.revision) this.contacts.set(writer.id, contact);
    }
    return this.contacts.size;
  }

  verifyPublication(publication, text) {
    const body = verify(publication, this.issuerPublic);
    if (body.scope !== this.scope || !this.identities.has(body.writer)
        || typeof body.fileId !== 'string' || !/^[a-zA-Z0-9_-]{1,128}$/.test(body.fileId)
        || typeof text !== 'string' || body.sha256 !== hash(Buffer.from(text))
        || body.bytes !== Buffer.byteLength(text)) throw new Error('invalid demo publication');
    return body;
  }

  /** Archive and obtain the issuer receipt before any peer announcement is queued. */
  async publish(text, { firstHop } = {}) {
    const result = await this.request('/archive/publish', {
      scope: this.scope, writer: this.identity.id, text,
    }, this.archiveUrl);
    const body = this.verifyPublication(result.publication, text);
    if (result.fileId !== body.fileId) throw new Error('demo publication identity mismatch');
    this.files.set(body.fileId, { publication: result.publication, text });
    const recipients = firstHop ? [firstHop] : [...this.contacts.keys()];
    for (const recipient of recipients) this.queue(result.publication, recipient);
    await this.drain();
    return result.publication;
  }

  /** Check before enqueue, then check again after any deliberate queue delay. */
  queue(publication, recipient, delayMs = this.delayNextTo.get(recipient) ?? 0) {
    const fileId = publication.body.fileId;
    const key = `${fileId}:${recipient}`;
    if (recipient === this.identity.id || this.scheduled.has(key)) return;
    if (!this.eligible(recipient) || !this.eligible(this.identity.id)) {
      this.expiryDrops += 1;
      this.expiredBeforeEnqueue += 1;
      return;
    }
    this.delayNextTo.delete(recipient);
    this.scheduled.add(key);
    this.enqueued += 1;
    const pending = this.send(publication, recipient, delayMs).catch((error) => {
      this.failures.push(error);
    }).finally(() => this.pending.delete(pending));
    this.pending.add(pending);
  }

  async send(publication, recipient, delayMs) {
    if (delayMs > 0) await new Promise((resolve) => setTimeout(resolve, delayMs));
    const contact = this.contacts.get(recipient);
    if (this.closed || !this.eligible(recipient) || !this.eligible(this.identity.id)
        || !contact || !active(contact.notAfterMs)) {
      this.expiryDrops += 1;
      this.expiredBeforeSend += 1;
      return;
    }
    const sender = this.identity.id;
    const senderProof = sign({ scope: this.scope, sender, recipient,
      fileId: publication.body.fileId }, this.identity);
    const sealed = seal({ publication, senderProof }, this.identities.get(recipient), {
      scope: this.scope, sender, recipient,
    });
    // This final check is adjacent to fetch; no await separates authorization and disclosure.
    if (!this.eligible(recipient) || !this.eligible(sender)) {
      this.expiryDrops += 1;
      this.expiredBeforeSend += 1;
      return;
    }
    const response = await fetch(contact.endpoint, { method: 'POST',
      headers: { 'content-type': 'application/json' }, body: canonical({ sender, sealed }),
      signal: AbortSignal.timeout(5000),
    });
    if (!response.ok) throw new Error(`demo peer refused (${response.status})`);
    this.forwarded += 1;
  }

  async handle(request) {
    if (request.method !== 'POST' || request.url !== '/gossip') throw new Error('demo route');
    const message = await bodyOf(request);
    const sender = this.identities.get(message.sender);
    if (!sender || !this.eligible(sender.id) || !this.eligible(this.identity.id)) {
      throw new Error('demo recipient or sender expired');
    }
    const inner = open(message.sealed, this.identity, {
      scope: this.scope, sender: sender.id, recipient: this.identity.id,
    });
    const proof = verify(inner.senderProof, sender.signPublic);
    if (proof.scope !== this.scope || proof.sender !== sender.id
        || proof.recipient !== this.identity.id
        || proof.fileId !== inner.publication?.body?.fileId) throw new Error('demo sender proof');
    const published = verify(inner.publication, this.issuerPublic);
    if (published.scope !== this.scope) throw new Error('demo publication scope');
    if (this.files.has(published.fileId)) return;
    const archived = await this.request('/archive/read', { fileId: published.fileId }, this.archiveUrl);
    this.verifyPublication(archived.publication, archived.text);
    if (canonical(archived.publication) !== canonical(inner.publication)) {
      throw new Error('demo archive receipt mismatch');
    }
    if (!this.eligible(sender.id) || !this.eligible(this.identity.id)) {
      throw new Error('demo recipient or sender expired during archive read');
    }
    this.files.set(published.fileId, archived);
    this.received += 1;
    for (const recipient of this.contacts.keys()) {
      if (recipient !== sender.id) this.queue(inner.publication, recipient);
    }
    await this.drain();
  }

  /** Await queued timers and sends, surfacing any refusal or archive verification failure. */
  async drain() {
    while (this.pending.size) await Promise.all([...this.pending]);
    if (this.failures.length) throw this.failures.shift();
  }

  /** Small name/count output only; no keys, ciphertexts or object identifiers. */
  status() {
    return { name: this.identity.name, files: this.files.size, received: this.received,
      forwarded: this.forwarded, enqueued: this.enqueued, expiryDrops: this.expiryDrops,
      expiredBeforeEnqueue: this.expiredBeforeEnqueue, expiredBeforeSend: this.expiredBeforeSend };
  }

  /** Drain owned work and close only this spike's ephemeral loopback listener. */
  async close() {
    this.closed = true;
    try {
      await this.drain();
    } finally {
      if (this.server) await new Promise((resolve, reject) => {
        this.server.close((error) => error ? reject(error) : resolve());
        this.server.closeIdleConnections();
      });
    }
  }
}
