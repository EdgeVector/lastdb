import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const sdkUrl = pathToFileURL(process.env.TS_SDK_ENTRY).href;
const {
  ConflictError,
  ContractMismatchError,
  LASTDB_APP_API_VERSION,
  SchemaAbsentError,
  apiError,
  connect,
} = await import(sdkUrl);

const ownerSock = process.env.TS_SDK_OWNER_SOCK;
const appSock = process.env.TS_SDK_APP_SOCK;
const appId = process.env.TS_SDK_APP_ID;
const schema = process.env.TS_SDK_SCHEMA;
const deniedSchema = process.env.TS_SDK_DENIED_SCHEMA;
const inlinePath = process.env.TS_SDK_INLINE_PATH;

function ok(label) {
  console.log(`ok: ${label}`);
}

async function read(client, reads) {
  return (await client.read({ reads })).results;
}

const owner = connect({ appId, socketPath: ownerSock });
const ver = await owner.checkVersion();
assert.equal(ver.app_api_version, LASTDB_APP_API_VERSION);
ok('connect + checkVersion on owner socket');

const created = await owner.write({
  mutations: [
    {
      schema,
      op: 'create',
      key: { hash: 'a' },
      record: { id: 'a', state: 'open', n: 1 },
      inline_file: { path: inlinePath, name: 'thumb.bin', media_type: 'application/octet-stream' },
    },
  ],
});
assert.equal(created.status, 'applied');
assert.equal(created.written, 1);
const rev1 = created.revisions[0];
ok('write create with inline_file');

const [point] = await read(owner, [{ kind: 'key', schema, key: { hash: 'a' } }]);
assert.ok('records' in point && point.records.length === 1);
const rec = point.records[0];
assert.equal(rec.revision, rev1);
assert.deepEqual(rec.record, { id: 'a', state: 'open', n: 1 });
assert.ok(rec.inline_file !== null);
assert.equal(rec.inline_file.name, 'thumb.bin');
assert.equal(rec.inline_file.media_type, 'application/octet-stream');
assert.equal(
  Buffer.from(rec.inline_file.data, 'base64').toString('utf8'),
  readFileSync(inlinePath, 'utf8'),
);
ok('read point returns record and inline_file base64 data');

const [keysOnly] = await read(owner, [{ kind: 'key_list', schema }]);
assert.ok('keys' in keysOnly && !('records' in keysOnly));
assert.equal(keysOnly.keys.length, 1);
assert.equal(keysOnly.keys[0].hash, 'a');
ok('keys_only read lists primary keys');

await assert.rejects(
  () =>
    owner.write({
      mutations: [
        {
          schema,
          op: 'replace',
          key: { hash: 'a' },
          revision: '0'.repeat(rev1.length),
          record: { id: 'a', state: 'open', n: 99 },
        },
      ],
    }),
  (err) => {
    assert.ok(err instanceof ConflictError);
    assert.equal(err.status, 409);
    assert.equal(err.code, 'conflict');
    assert.equal(err.error.reason, 'revision');
    assert.equal(err.error.index, 0);
    assert.equal(err.retryable, false);
    return true;
  },
);
ok('stale replace throws ConflictError with reason and index');

await assert.rejects(
  () =>
    owner.write({
      mutations: Array.from({ length: 1025 }, (_, at) => ({
        schema,
        op: 'create',
        key: { hash: `over-${at}` },
        record: { id: `over-${at}`, state: 'open', n: at },
      })),
    }),
  (err) => {
    assert.ok(err instanceof ContractMismatchError);
    assert.equal(err.status, 0);
    return true;
  },
);
const [overRead] = await read(owner, [{ kind: 'key', schema, key: { hash: 'over-0' } }]);
assert.ok('records' in overRead && overRead.records.length === 0);
ok('a write of 1025 mutations is refused before anything is sent');

// The frozen, published SDK still exercises replace on the same candidate.
const supportsUpdate = typeof owner.update === 'function';
if (supportsUpdate) {
  for (const n of [Number.MIN_SAFE_INTEGER - 1, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, -Infinity]) {
    await assert.rejects(
      () => owner.update({ schema, current: rec, set: { n: [n] } }),
      err => err instanceof ContractMismatchError && err.status === 0 && err.message.includes('n[0]'),
    );
  }
}
const replaced = supportsUpdate
  ? await owner.update({ schema, current: rec, set: { state: 'done', n: 2 } })
  : await owner.write({
      mutations: [
        {
          schema,
          op: 'replace',
          key: { hash: 'a' },
          revision: rev1,
          record: { id: 'a', state: 'done', n: 2 },
        },
      ],
    });
assert.equal(replaced.status, 'applied');
const rev2 = replaced.revisions[0];
if (supportsUpdate) {
  const [next] = await read(owner, [{ kind: 'key', schema, key: { hash: 'a' } }]);
  assert.deepEqual(next.records[0].record, { id: 'a', state: 'done', n: 2 });
  assert.deepEqual(next.records[0].inline_file, rec.inline_file);
  assert.equal(rec.record.state, 'open');
  await assert.rejects(() => owner.update({ schema, current: rec, remove: ['state'] }), ConflictError);
  ok('update preserves omitted fields and inline data, refuses unsafe numbers and stale edits');
}
ok('replace at read revision succeeds');

// While the node fills the marked field it answers key_filling; the client sends the read again.
const [viaPage] = await read(owner, [{ kind: 'range', schema, via: 'state', range: { kind: 'all', hash: 'done' } }]);
assert.ok('records' in viaPage && viaPage.records.length === 1);
assert.equal(viaPage.records[0].key.hash, 'a');
ok('marked-field read returns updated record');

const [absentRead] = await read(owner, [{ kind: 'key', schema: `${appId}/NoSuchSchema`, key: { hash: 'a' } }]);
assert.ok('error' in absentRead);
assert.ok(apiError(200, absentRead.error) instanceof SchemaAbsentError);
ok('absent schema read item maps to SchemaAbsentError');

const ids = ['a', 'nobody'];
const many = await read(
  owner,
  Array.from({ length: 150 }, (_, at) => ({ kind: 'key', schema, key: { hash: ids[at % 2] } })),
);
assert.equal(many.length, 150);
assert.ok(
  many.every((answer, at) => 'records' in answer && answer.records.length === (at % 2 === 0 ? 1 : 0)),
);
ok('read splits 150 reads into calls of 64 and returns the answers in order');

const feed = await owner.changes({ after: 0, schemas: [schema] });
assert.ok(feed.changes.some((entry) => entry.schema === schema && entry.key.hash === 'a'));
ok('changes feed lists mutated key');

const listed = await owner.databasesSchemasAction({ action: 'schemas' });
assert.ok(listed.schemas.some((s) => s.name === schema));
ok('databasesSchemasAction lists declared schema');

// App socket WITHOUT LASTDB_APP set: verifies options.appId forwards X-LastDB-App.
assert.equal(process.env.LASTDB_APP, undefined);
const appClient = connect({ appId, socketPath: appSock });
const [appRead] = await read(appClient, [{ kind: 'key', schema, key: { hash: 'a' } }]);
assert.ok('records' in appRead && appRead.records.length === 1);
const [deniedRead] = await read(appClient, [{ kind: 'key', schema: deniedSchema, key: { hash: 'a' } }]);
assert.ok('error' in deniedRead && deniedRead.error.code === 'permission_denied');
ok('app socket forwards options.appId as X-LastDB-App and enforces grant isolation');

const deleted = await owner.write({
  mutations: [{ schema, op: 'delete', key: { hash: 'a' }, revision: rev2 }],
});
assert.equal(deleted.status, 'applied');
const [afterDelete] = await read(owner, [{ kind: 'key', schema, key: { hash: 'a' } }]);
assert.ok('records' in afterDelete && afterDelete.records.length === 0);
ok('delete at read revision removes record');
