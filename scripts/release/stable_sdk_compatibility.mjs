import assert from 'node:assert/strict';
import { connect } from '@lastdb/app-sdk';

const db = await connect({ appId: 'sdkcompat', socketPath: process.env.LASTDB_SOCKET_PATH });
if (process.argv[2] !== '--version') {
  const schema = 'sdkcompat/Item';
  const key = { hash: 'typescript' };
  const record = { body: 'synthetic TypeScript SDK record' };
  const receipt = await db.write([{ schema, key, record, op: 'create' }]);
  assert.equal(receipt.revisions?.length, 1);
  const [page] = await db.read([{ schema, key }]);
  assert.equal(page.records?.length, 1);
  assert.deepEqual(page.records[0].key, { ...key, range: null });
  assert.deepEqual(page.records[0].record, record);
  assert.equal(page.records[0].revision, receipt.revisions[0]);
}
