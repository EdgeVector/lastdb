// Spike-only authority: opaque contact objects, offline leases and a local archive.
import { createServer } from 'node:http';
import { canonical, checkSealed, sign, verify } from './crypto.mjs';
import { ObjectStore, sha256 } from './store.mjs';

export async function readJson(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > 64 * 1024) throw new Error('Spike request exceeds 64 KiB');
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

export function json(response, code, value) {
  response.writeHead(code, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}

export async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  return `http://127.0.0.1:${server.address().port}`;
}

export async function closeServer(server) {
  server.closeAllConnections();
  await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
}

function authenticate({ identities, issuer, grantUntil, scope }, path, envelope) {
  const lease = verify(envelope.lease, issuer.signPublic);
  const member = identities.get(lease.subject);
  if (!member || lease.scope !== scope) throw new Error('Unknown board member');
  const now = Date.now();
  const grantEnd = grantUntil.get(member.id);
  if (!Number.isSafeInteger(lease.notAfterMs) || !Number.isSafeInteger(grantEnd)
      || now >= lease.notAfterMs || now >= grantEnd) {
    throw new Error('Expired board access');
  }
  const boxKeyHash = sha256(Buffer.from(member.boxPublic, 'base64'));
  const request = verify(envelope.request, member.signPublic);
  if (lease.boxKeyHash !== boxKeyHash || request.scope !== scope
      || request.subject !== member.id || request.method !== 'POST' || request.path !== path
      || request.payloadHash !== sha256(canonical(envelope.payload))
      || !Number.isSafeInteger(request.notAfterMs) || request.notAfterMs <= now
      || request.notAfterMs > Math.min(lease.notAfterMs, now + 5000)) {
    throw new Error('Invalid bound board request');
  }
  return member;
}

function checkCard(card, member, context, lease) {
  const body = verify(card, member.signPublic);
  if (Object.keys(body).sort().join(',') !== 'envelopes,notAfterMs,revision,scope,writer'
      || body.scope !== context.scope || body.writer !== member.id
      || !Number.isSafeInteger(body.revision) || body.revision < 1
      || !Number.isSafeInteger(body.notAfterMs) || body.notAfterMs <= Date.now()
      || body.notAfterMs > Math.min(lease.notAfterMs, Date.now() + 120000)
      || !Array.isArray(body.envelopes) || body.envelopes.length > 16
      || Buffer.byteLength(canonical(card)) > 32 * 1024) {
    throw new Error('Invalid contact card');
  }
  const seen = new Set();
  for (const envelope of body.envelopes) {
    if (Object.keys(envelope).sort().join(',') !== 'recipient,sealed'
        || seen.has(envelope.recipient) || !context.identities.has(envelope.recipient)) {
      throw new Error('Invalid contact recipient');
    }
    seen.add(envelope.recipient);
    checkSealed(envelope.sealed);
  }
}

async function route(path, payload, member, lease, context, store, stats) {
  if (path === '/cards/publish') {
    checkCard(payload, member, context, lease);
    await store.putCard(payload);
    stats.cardWrites++;
    return { stored: true };
  }
  if (path === '/cards/read') {
    stats.cardReads++;
    return (await store.cards()).filter(card => card.body.notAfterMs > Date.now());
  }
  if (path === '/archive/publish') {
    if (member.id !== context.publisherId || payload.scope !== context.scope
        || payload.writer !== member.id || typeof payload.text !== 'string'
        || Buffer.byteLength(payload.text) > 8192) throw new Error('Invalid spike log');
    const stored = await store.putBytes(payload.text);
    const publication = await store.publish(stored.fileId,
      sign({ scope: context.scope, writer: member.id, ...stored }, context.issuer));
    stats.archiveWrites++;
    return { fileId: stored.fileId, publication };
  }
  if (path === '/archive/read') {
    if (!/^[a-f0-9]{64}$/.test(payload.fileId)) throw new Error('Invalid file id');
    stats.archiveReads++;
    return store.log(payload.fileId);
  }
  throw new Error('Unknown spike operation');
}

export async function createBoard(context) {
  const store = new ObjectStore(context.home);
  await store.start();
  const stats = { cardWrites: 0, cardReads: 0, archiveWrites: 0, archiveReads: 0, expiredRefusals: 0 };
  const server = createServer(async (request, response) => {
    try {
      if (request.method !== 'POST') throw new Error('POST required');
      const envelope = await readJson(request);
      const member = authenticate(context, request.url, envelope);
      const lease = envelope.lease.body;
      const result = await route(request.url, envelope.payload, member, lease, context, store, stats);
      // Recheck after awaited storage; no asynchronous work separates this gate and disclosure.
      authenticate(context, request.url, envelope);
      json(response, 200, result);
    } catch (error) {
      if (error.message === 'Expired board access') stats.expiredRefusals++;
      json(response, 403, { refused: error.message });
    }
  });
  const url = await listen(server);
  return { url, stats, store, close: () => closeServer(server) };
}
