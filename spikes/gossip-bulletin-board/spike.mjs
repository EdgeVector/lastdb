// One bounded operational demonstration. No LastDB daemon, cloud credentials or real data.
import { randomUUID } from 'node:crypto';
import { mkdtemp, realpath, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createBoard } from './board.mjs';
import { canonical, identity, sign } from './crypto.mjs';
import { Peer } from './peer.mjs';
import { sha256 } from './store.mjs';

function publicIdentities(nodes) {
  return new Map(nodes.map(node => [node.id, {
    id: node.id, name: node.name, signPublic: node.signPublic, boxPublic: node.boxPublic,
  }]));
}

function issueLease(issuer, node, scope, notAfterMs) {
  return sign({ scope, subject: node.id, notAfterMs,
    boxKeyHash: sha256(Buffer.from(node.boxPublic, 'base64')) }, issuer);
}

// Deliberately send the expired proof to observe the real board response, without a client guard.
async function staleRead(node, lease, scope, url) {
  const payload = {};
  const request = sign({ scope, subject: node.id, method: 'POST', path: '/cards/read',
    payloadHash: sha256(canonical(payload)), notAfterMs: lease.body.notAfterMs }, node);
  const response = await fetch(url + '/cards/read', { method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: canonical({ lease, request, payload }), signal: AbortSignal.timeout(5000),
  });
  return { status: response.status, response: await response.json() };
}

async function operation(home) {
  const issuer = identity('synthetic ExeMem issuer');
  const nodes = ['A', 'B', 'C'].map(identity);
  const identities = publicIdentities(nodes);
  const scope = `synthetic-${randomUUID()}`;
  const now = Date.now();
  const grantUntil = new Map(nodes.map((node, index) => [node.id, now + (index === 2 ? 4000 : 60000)]));
  const board = await createBoard({ home, scope, issuer, identities, grantUntil,
    publisherId: nodes[0].id });
  const peers = [];
  try {
    for (const node of nodes) {
      const peer = new Peer({ identity: node, issuerPublic: issuer.signPublic,
        lease: issueLease(issuer, node, scope, grantUntil.get(node.id)), identities,
        boardUrl: board.url, archiveUrl: board.url, grantUntil, scope });
      peers.push(peer);
      await peer.start();
    }
    await Promise.all(peers.map(peer => peer.advertise()));
    await Promise.all(peers.map(peer => peer.discover()));
    const storedCards = await board.store.cards();
    const discovery = {
      contactsPerNode: peers.map(peer => ({ name: peer.name, count: peer.contacts.size })),
      objects: storedCards.length,
      storedAddressVisible: canonical(storedCards).includes('http://127.0.0.1'),
    };
    const [a, b, c] = peers;
    await a.publish('first synthetic mutation log', { firstHop: b.id });
    const firstDelivery = peers.map(peer => peer.status());

    // Queue at B while C is eligible; the actual delayed transmission runs after C expires.
    const recipientEligibleBeforeQueue = Date.now() < grantUntil.get(c.id);
    b.delayNextTo.set(c.id, Math.max(1, grantUntil.get(c.id) - Date.now() + 150));
    await a.publish('second synthetic mutation log', { firstHop: b.id });
    await Promise.all(peers.map(peer => peer.drain()));
    const afterExpiry = peers.map(peer => peer.status());
    const expiredBoardRead = await staleRead(nodes[2], c.lease, scope, board.url);
    return { wire: 'spike-v0', provider: 'local filesystem, not R2', transport: 'loopback HTTP',
      discovery, firstDelivery, recipientEligibleBeforeQueue, afterExpiry,
      expiredBoardRead, serviceOperations: board.stats,
      cloudRequests: 0, dynamoDBRequests: 0, customerData: false };
  } finally {
    const results = await Promise.allSettled(peers.map(peer => peer.close()));
    await board.close();
    const failed = results.find(result => result.status === 'rejected');
    if (failed) throw failed.reason;
  }
}

async function main() {
  if (process.env.CI !== 'true') throw new Error('Run this operation in its isolated CI workflow.');
  const parent = await realpath(tmpdir());
  const home = await mkdtemp(join(parent, 'lastdb-gossip-spike-'));
  try {
    const result = await operation(home);
    console.log(JSON.stringify(result, null, 2));
  } finally {
    // This exact directory was created by this invocation and contains no identity keys.
    if (await realpath(home) !== home || !home.startsWith(join(parent, 'lastdb-gossip-spike-'))) {
      throw new Error('Refusing cleanup outside the owned spike home');
    }
    await rm(home, { recursive: true });
  }
}

main().catch(error => { console.error(`Gossip spike failed: ${error.message}`); process.exitCode = 1; });
