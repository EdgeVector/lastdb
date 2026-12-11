// The data layer of the shared list. Every call names the shared database.
import { randomUUID } from 'node:crypto';
import { connect, type LastDbClient, type Record as Item } from '@lastdb/app-sdk';
import manifest from './lastdb-app.json';

export const appId = manifest.app_id;
export const LIST = 'groceries';
export type { Item };

const [definition] = manifest.schemas;
const schema = `${appId}/${definition?.name}`;

/** `lastdb dev exec NODE --` sets the node's socket and the org database for each person. */
export function target(): { db: Promise<LastDbClient>; database: string } {
  const socketPath = process.env.LASTDB_SOCKET_PATH;
  const database = process.env.LASTDB_DEV_DATABASE_ID;
  if (!socketPath || !database) throw new Error('Run this through lastdb dev exec NODE -- ... in an org session.');
  return { db: connect({ appId, socketPath }), database };
}

/** Place the manifest's schema in the shared database. Only a node that may write to it can do this. */
export async function declare(db: LastDbClient, database: string): Promise<string> {
  const fields = definition?.fields ?? {};
  const names = Object.keys(fields).sort();
  const spec = (name: string) => fields[name as keyof typeof fields] as { type: string; description: string; alternate_key?: boolean };
  const reply = await db.databases({
    action: 'declare_schema',
    app_id: appId,
    database,
    schema: {
      name: definition?.name ?? 'Item',
      descriptive_name: definition?.name ?? 'Item',
      purpose_statement: definition?.purpose_statement,
      schema_type: definition?.schema_type,
      record_keys: { ...definition?.record_keys, alternates: {} },
      fields: names,
      field_types: Object.fromEntries(names.map((n) => [n, spec(n).type])),
      field_descriptions: Object.fromEntries(names.map((n) => [n, spec(n).description])),
      field_keys: Object.fromEntries(names.filter((n) => spec(n).alternate_key).map((n) => [n, { alternate_key: true }])),
    },
  });
  return reply.schema_name;
}

/** What this node may do in the shared database, and the role it holds there. */
export async function whoAmI(db: LastDbClient, database: string): Promise<string> {
  const row = (await db.listDatabases()).find((candidate) => candidate.id === database);
  if (row === undefined) return 'this node does not hold the shared database';
  return `role=${row.role ?? 'none'} write=${row.may?.write ?? false} read=${row.may?.read ?? false}`;
}

/** A time-ordered range, so the list reads oldest first. */
export function itemId(): string {
  return `${new Date().toISOString()}-${randomUUID().slice(0, 8)}`;
}

export async function addItem(db: LastDbClient, database: string, text: string): Promise<string> {
  const id = itemId();
  const record = { list_id: LIST, item_id: id, item_text: text, item_state: 'open' };
  const answer = await db.write([{ database, schema, op: 'create', key: { hash: LIST, range: id }, record }]);
  if (answer.status !== 'applied') throw new Error(`Expected a direct write, received ${answer.status}.`);
  return id;
}

/** Read the list, or only the items in one state through the alternate key. */
export async function readItems(db: LastDbClient, database: string, state?: string): Promise<Item[]> {
  const items: Item[] = [];
  let cursor: string | undefined;
  do {
    const range = { hash: state ?? LIST };
    const [result] = await db.read([{ database, schema, ...(state ? { via: 'item_state' } : {}), range, ...(cursor ? { cursor } : {}) }]);
    if (result === undefined || 'error' in result) throw new Error(result === undefined ? 'no result' : result.error.code);
    if ('keys' in result) throw new Error('Unexpected key page.');
    items.push(...result.records);
    cursor = result.next_cursor ?? undefined;
  } while (cursor !== undefined);
  return items;
}

export async function markDone(db: LastDbClient, database: string, id: string): Promise<void> {
  const [result] = await db.read([{ database, schema, key: { hash: LIST, range: id } }]);
  const current = result !== undefined && 'records' in result ? result.records[0] : undefined;
  if (current === undefined) throw new Error(`No item ${id}.`);
  await db.write([{ database, schema, op: 'replace', key: current.key, revision: current.revision, record: { ...current.record, item_state: 'done' } }]);
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
