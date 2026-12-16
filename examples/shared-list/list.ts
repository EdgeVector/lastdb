// The data layer of the shared list. Every call names the shared database.
import { randomUUID } from 'node:crypto';
import { connectApp, type DatabasesSchema, type Key, type KeyInput, type AppClient, type Record as Item } from '@lastdb/app-sdk';
import manifest from './lastdb-app.json';

export const appId = manifest.app_id;
export const LIST = 'groceries';
export type { Item };

const [definition] = manifest.schemas;
const schema = `${appId}/${definition?.name}`;

/** `lastdb dev exec NODE --` sets the node's socket and the org database for each person. */
export function target(): { db: AppClient; database: string } {
  const socketPath = process.env.LASTDB_SOCKET_PATH;
  const database = process.env.LASTDB_DEV_DATABASE_ID;
  if (!socketPath || !database) throw new Error('Run this through lastdb dev exec NODE -- ... in an org session.');
  return { db: connectApp({ appId, socketPath }), database };
}

/** Place the manifest's schema in the shared database. Only a node that may write to it can do this. */
export async function declare(db: AppClient, database: string): Promise<string> {
  if (definition === undefined) throw new Error('The manifest declares no schema.');
  // The manifest holds the schema in the same list form the declaration takes.
  const reply = await db.databasesDeclareSchemaAction({
    action: 'declare_schema',
    app_id: appId,
    database,
    schema: definition as DatabasesSchema,
  });
  return reply.schema_name;
}

/** What this node may do in the shared database, and the role it holds there. */
export async function whoAmI(db: AppClient, database: string): Promise<string> {
  const row = (await db.databasesListAction({ action: 'list' })).databases.find((candidate) => candidate.id === database);
  if (row === undefined) return 'this node does not hold the shared database';
  return `role=${row.role ?? 'none'} write=${row.may?.write ?? false} read=${row.may?.read ?? false}`;
}

/** A time-ordered range, so the list reads oldest first. */
export function itemId(): string {
  return `${new Date().toISOString()}-${randomUUID().slice(0, 8)}`;
}

export async function addItem(db: AppClient, database: string, text: string): Promise<string> {
  const id = itemId();
  const record = { list_id: LIST, item_id: id, item_text: text, item_state: 'open' };
  const answer = await db.write({ mutations: [{ database, schema, op: 'create', key: { hash: LIST, range: id }, record }] });
  if (answer.status !== 'applied') throw new Error(`Expected a direct write, received ${answer.status}.`);
  return id;
}

/** Read the list, or only the items in one state through the alternate key. */
export async function readItems(db: AppClient, database: string, state?: string): Promise<Item[]> {
  const items: Item[] = [];
  let cursor: string | undefined;
  do {
    const range = { kind: 'all' as const, hash: state ?? LIST };
    const { results: [result] } = await db.read({ reads: [{ kind: 'range', database, schema, ...(state ? { via: 'item_state' } : {}), range, ...(cursor ? { cursor } : {}) }] });
    if (result === undefined || 'error' in result) throw new Error(result === undefined ? 'no result' : result.error.code);
    if ('keys' in result) throw new Error('Unexpected key page.');
    items.push(...result.records);
    cursor = result.next_cursor ?? undefined;
  } while (cursor !== undefined);
  return items;
}

export async function markDone(db: AppClient, database: string, id: string): Promise<void> {
  const { results: [result] } = await db.read({ reads: [{ kind: 'key', database, schema, key: { hash: LIST, range: id } }] });
  const current = result !== undefined && 'records' in result ? result.records[0] : undefined;
  if (current === undefined) throw new Error(`No item ${id}.`);
  await db.write({ mutations: [{ database, schema, op: 'replace', key: keyInput(current.key), revision: current.revision, record: { ...current.record, item_state: 'done' } }] });
}

/** The request form of a key a reply returned. */
function keyInput(key: Key): KeyInput {
  if (key.hash === null) throw new Error('The record has no hash.');
  return key.range === null ? { hash: key.hash } : { hash: key.hash, range: key.range };
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
