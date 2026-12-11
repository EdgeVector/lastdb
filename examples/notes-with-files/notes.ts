// The data layer of the example: every call is one batched read or write.
import { createHash, randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, readFileSync, statSync } from 'node:fs';
import { basename, join } from 'node:path';
import {
  connect,
  isKeyFilling,
  type FileLink,
  type Key,
  type KeyInput,
  type LastDbClient,
  type ReadItem,
  type Record as Note,
  type WriteCreate,
  type WriteItem,
} from '@lastdb/app-sdk';
import manifest from './lastdb-app.json';

export const appId = manifest.app_id;
export const schema = `${appId}/Note`;
export type { Note };

/** The node's app socket and app id come from `lastdb dev exec --as-app` (or the launcher). */
export async function open(): Promise<LastDbClient> {
  const socketPath = process.env.LASTDB_SOCKET_PATH;
  if (!socketPath || process.env.LASTDB_APP !== appId) {
    throw new Error(`Run as ${appId} through lastdb dev exec --as-app or install it from the registry.`);
  }
  return connect({ appId, socketPath });
}

export interface NewNote {
  notebook: string;
  title: string;
  tag?: string;
  file?: FileLink;
}

let counter = 0;

/** A note id that sorts by creation time, so a range read lists a notebook oldest first. */
export function noteId(): string {
  counter += 1;
  return `${new Date().toISOString()}-${String(counter).padStart(3, '0')}-${randomUUID().slice(0, 8)}`;
}

/** Write many notes in one request. The list commits all or nothing. */
export async function addNotes(db: LastDbClient, notes: NewNote[]): Promise<Key[]> {
  const mutations: WriteItem[] = notes.map((note) => {
    const id = noteId();
    const record: Record<string, string> = { notebook_id: note.notebook, note_id: id, note_title: note.title };
    if (note.tag !== undefined) record['note_tag'] = note.tag;
    const create: WriteCreate = { schema, op: 'create', key: { hash: note.notebook, range: id }, record };
    if (note.file !== undefined) create.file = note.file;
    return create;
  });
  const answer = await db.write(mutations);
  if (answer.status !== 'applied') throw new Error(`Expected the write to apply, received ${answer.status}.`);
  return mutations.map((m) => ({ hash: m.key.hash, range: m.key.range ?? null }));
}

/** The request form of a key a reply returned. */
function keyInput(key: Key): KeyInput {
  if (key.hash === null) throw new Error('The key has no hash.');
  return key.range === null ? { hash: key.hash } : { hash: key.hash, range: key.range };
}

/** Follow `next_cursor` until the node says there are no more pages. */
async function pages(db: LastDbClient, item: ReadItem): Promise<Array<Note | Key>> {
  const found: Array<Note | Key> = [];
  let cursor: string | undefined;
  for (;;) {
    const [result] = await db.read([cursor === undefined ? item : { ...item, cursor }]);
    if (result === undefined) throw new Error('The node answered a read with no result.');
    if ('error' in result) {
      if (isKeyFilling(result)) {
        await new Promise((resolve) => setTimeout(resolve, 500));
        continue;
      }
      throw new Error(`${result.error.code}: ${result.error.message}`);
    }
    found.push(...('records' in result ? result.records : result.keys));
    if (result.next_cursor === null) return found;
    cursor = result.next_cursor;
  }
}

/** Every note of one notebook, in range order: a range read under one hash. */
export async function listNotebook(db: LastDbClient, notebook: string): Promise<Note[]> {
  return (await pages(db, { schema, range: { hash: notebook } })) as Note[];
}

/** Every note that carries a tag, in any notebook: a read through the alternate key. */
export async function listTagged(db: LastDbClient, tag: string): Promise<Note[]> {
  return (await pages(db, { schema, via: 'note_tag', range: { hash: tag } })) as Note[];
}

/** The primary key of every note. LastDB has no filter on a field value: list keys, then read by key. */
export async function listKeys(db: LastDbClient): Promise<Key[]> {
  return (await pages(db, { schema, keys_only: true })) as Key[];
}

/** Read many notes by key. A request holds at most 64 reads, so send them in chunks. */
export async function readNotes(db: LastDbClient, keys: Key[], withFile = false): Promise<Note[]> {
  const notes: Note[] = [];
  for (let start = 0; start < keys.length; start += 64) {
    const items: ReadItem[] = keys.slice(start, start + 64).map((key) => ({
      schema,
      key: keyInput(key),
      ...(withFile ? { file: true } : {}),
    }));
    for (const result of await db.read(items)) {
      if ('error' in result) throw new Error(`${result.error.code}: ${result.error.message}`);
      if ('records' in result && result.records[0] !== undefined) notes.push(result.records[0]);
    }
  }
  return notes;
}

/** Copy the attached file of one note into `directory`. The node names the path of its bytes. */
export async function download(db: LastDbClient, key: Key, directory: string): Promise<string> {
  const [note] = await readNotes(db, [key], true);
  const path = note?.file?.path;
  if (note === undefined || note.file === null || !path) throw new Error('The note has no file on this device.');
  mkdirSync(directory, { recursive: true });
  const target = join(directory, note.file.name ?? basename(path));
  copyFileSync(path, target);
  if (statSync(target).size !== note.file.size) throw new Error('The copied file has the wrong size.');
  return target;
}

export function sha256(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}
