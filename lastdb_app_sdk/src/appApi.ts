/**
 * App API: `POST /v1/read`, `POST /v1/write`, `POST /v1/x/app_bind`, `POST /v1/x/changes`, `POST /v1/x/databases`, and `POST /v1/x/mailbox`.
 * A refused reply throws {@link AppApiError}. A failed read in a list is a result.
 * Request and reply types live in `appApi.generated.ts`.
 */

import { appApiFailure } from './appApiError.js';
import type * as Api from './appApi.generated.js';
import { fileLinkBody, parseFile, parseInlineFile } from './appApiFile.js';
import type { ClientContext } from './databases.js';
import { UnexpectedResponseError } from './errors.js';
import { isObject } from './responseParsers.js';
import type { JsonValue } from './types.js';
import type { MailboxReply, MailboxRequest } from './mailbox.js';

export {
  AppApiError, BUSY_CODES, isBusy, isKeyFilling, isSchemaAbsent, KEY_FILLING_CODE, SCHEMA_ABSENT_CODE,
} from './appApiError.js';

/** Reply from `POST /api/apps/register`. `app` is the app id. There is no expiry. */
export interface AppRegistration {
  /** The app id the node registered. */
  app: string;
}

const READ_PATH = '/v1/read';
const WRITE_PATH = '/v1/write';
const APP_BIND_PATH = '/v1/x/app_bind';
const CHANGES_PATH = '/v1/x/changes';
const DATABASES_PATH = '/v1/x/databases';

/** Owner JSON for one `databases` action. */
export type DatabasesReplyFor<T extends Api.DatabasesRequest> =
  T extends { action: 'list' } ? Api.DatabasesListReply
  : T extends { action: 'create' | 'accept' } ? Api.DatabasesDatabaseReply
  : T extends { action: 'schemas' } ? Api.DatabasesSchemasReply
  : T extends { action: 'declare_schema' } ? Api.DatabasesDeclareReply
  : T extends { action: 'grant' | 'remove_member' } ? Api.DatabasesGrantReply
  : T extends { action: 'grants' } ? Api.DatabasesGrantsReply
  : T extends { action: 'heads' } ? Api.DatabasesHeadsReply
  : T extends { action: 'relays' } ? Api.DatabasesRelaysReply
  : T extends { action: 'bootstrap_relay' } ? Api.DatabasesBootstrapRelayReply
  : T extends { action: 'share_link' } ? Api.DatabasesShareLinkReply
  : T extends { action: 'write_status' } ? Api.DatabasesStatusReply
  : T extends { action: 'publication_status' } ? Api.DatabasesGrantReply
  : never;

function invalid(message: string, body: unknown): UnexpectedResponseError {
  return new UnexpectedResponseError(message, 200, body);
}

function resolveAppHeader(ctx: ClientContext): string {
  const trimmed = ctx.appId.trim();
  if (ctx.hasExplicitAppId) return trimmed;
  if (ctx.hasExplicitAppHeader) return '';
  const envApp = process.env.LASTDB_APP?.trim() || process.env.LASTDB_APP_ID?.trim() || '';
  if (ctx.hasExplicitSocketPath && ctx.isBoundAppSocket && trimmed.length > 0 && trimmed !== envApp) {
    return trimmed;
  }
  return envApp || (ctx.isAppSocket ? trimmed : '');
}

function appHeaders(ctx: ClientContext, extra?: Record<string, string>): Record<string, string> | undefined {
  const app = resolveAppHeader(ctx);
  if (!app && !extra) return undefined;
  return app ? { ...(extra ?? {}), 'X-LastDB-App': app } : extra;
}

async function postAppApi(ctx: ClientContext, path: string, body: unknown, extra?: Record<string, string>): Promise<unknown> {
  const headers = appHeaders(ctx, extra);
  const opts = headers ? { body, headers } : { body };
  const res = await ctx.transport.send('POST', path, opts);
  if (res.status !== 200) throw appApiFailure(res.status, res.body, res.retryAfter);
  return res.body;
}

export async function executeAppMailbox(ctx: ClientContext, request: MailboxRequest): Promise<MailboxReply> {
  const body = await postAppApi(ctx, '/v1/x/mailbox', request);
  if (!isObject(body) || body['ok'] !== true) throw invalid('invalid mailbox reply', body);
  return body as MailboxReply;
}

function keyBody(key: Api.KeyInput): Record<string, string | null> {
  const body: Record<string, string | null> = {};
  if (key.hash !== undefined) body.hash = key.hash;
  if (key.range !== undefined) body.range = key.range;
  return body;
}

/** Text bounds for the primary key and a named key; lists of typed values for a marked field. */
function rangeBody(range: Api.Range): Record<string, unknown> {
  const body: Record<string, unknown> = {};
  const parts: { hash?: unknown; prefix?: unknown; start?: unknown; end?: unknown } = range;
  for (const name of ['hash', 'prefix', 'start', 'end'] as const) {
    const value = parts[name];
    if (typeof value === 'string' || (name !== 'hash' && Array.isArray(value))) body[name] = value;
  }
  return body;
}

function readItemBody(item: Api.ReadItem): Record<string, unknown> {
  const body: Record<string, unknown> = { schema: item.schema };
  if (item.database !== undefined) body.database = item.database;
  if (item.via !== undefined) body.via = item.via;
  if (item.limit !== undefined) body.limit = item.limit;
  if (item.cursor !== undefined) body.cursor = item.cursor;
  if (item.keys_only !== undefined) body.keys_only = item.keys_only;
  if (item.file !== undefined) body.file = item.file;
  if ('file_dir' in item && item.file_dir !== undefined) body.file_dir = item.file_dir;
  if (item.key !== undefined) body.key = keyBody(item.key);
  if (item.range !== undefined) body.range = rangeBody(item.range);
  return body;
}

function mutationBody(mutation: Api.WriteItem): Record<string, unknown> {
  const body: Record<string, unknown> = {
    schema: mutation.schema,
    op: mutation.op,
    key: keyBody(mutation.key),
  };
  if (mutation.database !== undefined) body.database = mutation.database;
  if (mutation.op === 'delete') {
    body.revision = mutation.revision;
    return body;
  }
  body.record = mutation.record;
  if (mutation.file !== undefined) {
    body.file = mutation.file === null ? null : fileLinkBody(mutation.file);
  }
  if (mutation.inline_file !== undefined) {
    body.inline_file =
      mutation.inline_file === null ? null : fileLinkBody(mutation.inline_file);
  }
  if (mutation.op === 'replace') body.revision = mutation.revision;
  return body;
}

function changesBody(options: Api.ChangesRequest): Record<string, unknown> {
  const body: Record<string, unknown> = {};
  if (options.after !== undefined) body.after = options.after;
  if (options.limit !== undefined) body.limit = options.limit;
  if (options.schemas !== undefined) body.schemas = options.schemas;
  if (options.database !== undefined) body.database = options.database;
  if (options.refresh !== undefined) body.refresh = options.refresh;
  return body;
}

function parseKey(value: JsonValue | undefined, body: unknown): Api.Key {
  if (!isObject(value) || !('hash' in value) || !('range' in value)) {
    throw invalid('app API returned an invalid key', body);
  }
  const hash = value['hash'];
  const range = value['range'];
  if (
    (hash !== null && typeof hash !== 'string') ||
    (range !== null && typeof range !== 'string')
  ) {
    throw invalid('app API returned an invalid key', body);
  }
  return { hash, range };
}

function parseCursor(value: JsonValue | undefined, body: unknown): string | null {
  if (value === null) return null;
  if (typeof value === 'string') return value;
  throw invalid('app API returned an invalid cursor', body);
}

/** A missing key is absent. Null is not the contract: the node omits the key. */
function parseAuthor(value: JsonValue | undefined, body: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value === 'string' && value.length > 0) return value;
  throw invalid('app API returned an invalid record', body);
}

function parseRecord(value: JsonValue, body: unknown): Api.Record {
  if (!isObject(value) || typeof value['revision'] !== 'string' || value['revision'].length === 0) {
    throw invalid('app API returned an invalid record', body);
  }
  if (!isObject(value['record'])) throw invalid('app API returned an invalid record', body);
  const record: Api.Record = {
    key: parseKey(value['key'], body),
    revision: value['revision'],
    record: value['record'],
    file: parseFile(value['file'], body),
    inline_file: parseInlineFile(value['inline_file'], body),
  };
  const createdBy = parseAuthor(value['created_by'], body);
  const updatedBy = parseAuthor(value['updated_by'], body);
  if (createdBy !== undefined) record.created_by = createdBy;
  if (updatedBy !== undefined) record.updated_by = updatedBy;
  return record;
}

function parseItemError(value: Record<string, JsonValue>, body: unknown): Api.Error {
  const code = value['code'];
  const message = value['message'];
  if (typeof code !== 'string' || code.length === 0 || typeof message !== 'string') {
    throw invalid('app API returned an invalid read error', body);
  }
  // Forward-compatible: accept additive error codes and reasons from newer daemons.
  const error: Api.Error = { code: code as Api.ErrorCode, message };
  if ('index' in value) {
    const index = value['index'];
    if (typeof index !== 'number' || !Number.isSafeInteger(index) || index < 0) {
      throw invalid('app API returned an invalid read error', body);
    }
    error.index = index;
  }
  if ('reason' in value) {
    const reason = value['reason'];
    if (typeof reason !== 'string' || reason.length === 0) {
      throw invalid('app API returned an invalid read error', body);
    }
    error.reason = reason as Api.ErrorReason;
  }
  return error;
}

function parseReadResult(value: JsonValue, body: unknown): Api.ReadResult {
  if (!isObject(value)) throw invalid('app API returned an invalid read result', body);
  if ('error' in value) {
    const error = value['error'];
    if (!isObject(error)) throw invalid('app API returned an invalid read error', body);
    return { error: parseItemError(error, body) };
  }
  if (!('next_cursor' in value)) throw invalid('app API returned a read result with no cursor', body);
  const nextCursor = parseCursor(value['next_cursor'], body);
  if ('records' in value && !('keys' in value)) {
    if (!Array.isArray(value['records'])) throw invalid('app API returned invalid records', body);
    return { records: value['records'].map((row) => parseRecord(row, body)), next_cursor: nextCursor };
  }
  if ('keys' in value && !('records' in value)) {
    if (!Array.isArray(value['keys'])) throw invalid('app API returned invalid keys', body);
    return { keys: value['keys'].map((key) => parseKey(key, body)), next_cursor: nextCursor };
  }
  throw invalid('app API returned a read result with no records or keys', body);
}

function parseReadResults(body: unknown, expected: number): Api.ReadResult[] {
  if (!isObject(body) || !Array.isArray(body['results']) || body['results'].length !== expected) {
    throw invalid(`app read returned a malformed reply (expected ${expected} results)`, body);
  }
  return body['results'].map((item) => parseReadResult(item, body));
}

function parseWriteResult(body: unknown, expected: number): Api.WriteResult {
  if (!isObject(body) || !Array.isArray(body['revisions'])) {
    throw invalid('app API write returned an invalid receipt', body);
  }
  const revisions: string[] = [];
  for (const revision of body['revisions']) {
    if (typeof revision !== 'string' || revision.length === 0) {
      throw invalid('app API write returned an invalid revision', body);
    }
    revisions.push(revision);
  }
  if (body['written'] !== expected || revisions.length !== expected) {
    throw invalid('app API write returned an invalid written count', body);
  }
  return { status: 'applied', written: expected, revisions };
}

function parseWritePending(body: unknown): Api.WritePending {
  if (
    !isObject(body) ||
    body['status'] !== 'pending' ||
    typeof body['mutation_id'] !== 'string' ||
    typeof body['submission_sequence'] !== 'number'
  ) {
    throw new UnexpectedResponseError('app API write returned an invalid pending reply', 202, body);
  }
  return {
    status: 'pending',
    mutation_id: body['mutation_id'],
    submission_sequence: body['submission_sequence'],
  };
}

function parseCount(value: JsonValue | undefined, label: string, body: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw invalid(`app API changes returned an invalid ${label}`, body);
  }
  return value;
}

function parseChange(value: JsonValue, body: unknown): Api.ChangeEntry {
  if (!isObject(value) || typeof value['schema'] !== 'string' || typeof value['deleted'] !== 'boolean') {
    throw invalid('app API changes returned an invalid entry', body);
  }
  return {
    seq: parseCount(value['seq'], 'seq', body),
    schema: value['schema'],
    key: parseKey(value['key'], body),
    deleted: value['deleted'],
  };
}

function parseChanges(body: unknown): Api.ChangesReply {
  if (
    !isObject(body) ||
    typeof body['id'] !== 'string' ||
    body['id'].length === 0 ||
    typeof body['gap'] !== 'boolean' ||
    !Array.isArray(body['changes'])
  ) {
    throw invalid('app API changes returned an invalid page', body);
  }
  return {
    id: body['id'],
    head: parseCount(body['head'], 'head', body),
    through: parseCount(body['through'], 'through', body),
    gap: body['gap'],
    changes: body['changes'].map((entry) => parseChange(entry, body)),
  };
}

export async function executeAppRead(
  ctx: ClientContext,
  reads: readonly Api.ReadItem[],
): Promise<Api.ReadResult[]> {
  const body = await postAppApi(ctx, READ_PATH, { reads: reads.map(readItemBody) });
  return parseReadResults(body, reads.length);
}

export async function executeAppWrite(
  ctx: ClientContext,
  mutations: readonly Api.WriteItem[],
  idempotencyKey?: string,
): Promise<Api.WriteResult | Api.WritePending> {
  const body = { mutations: mutations.map(mutationBody) };
  // The id of the proposal, where the write becomes one. A write the node applies does not read it.
  const extra = idempotencyKey !== undefined ? { 'Idempotency-Key': idempotencyKey } : undefined;
  const headers = appHeaders(ctx, extra);
  const opts = headers ? { body, headers } : { body };
  const res = await ctx.transport.send('POST', WRITE_PATH, opts);
  // 202: this node may only propose changes to the database. The write is a proposal now.
  if (res.status === 202) return parseWritePending(res.body);
  if (res.status !== 200) throw appApiFailure(res.status, res.body, res.retryAfter);
  return parseWriteResult(res.body, mutations.length);
}

export async function executeAppChanges(
  ctx: ClientContext,
  options: Api.ChangesRequest,
): Promise<Api.ChangesReply> {
  const body = await postAppApi(ctx, CHANGES_PATH, changesBody(options));
  return parseChanges(body);
}

export async function executeAppBind(
  ctx: ClientContext,
  request: Api.AppBindExtensionRequest,
): Promise<Api.AppBindExtensionReply> {
  const payload: Record<string, unknown> = { app: request.app };
  if (request.database !== undefined) payload.database = request.database;
  if (request.launcher_dir !== undefined) payload.launcher_dir = request.launcher_dir;
  const extra = { 'X-LastDB-Consumer-Pid': String(process.pid) };
  const body = await postAppApi(ctx, APP_BIND_PATH, payload, extra);
  if (!isObject(body) || typeof body['socket'] !== 'string' || typeof body['data_dir'] !== 'string') {
    throw invalid('app API app_bind returned an invalid reply', body);
  }
  return { socket: body['socket'], data_dir: body['data_dir'] };
}

/** `POST /v1/x/databases`. The body and reply are the owner JSON. */
export async function executeAppDatabases<T extends Api.DatabasesRequest>(
  ctx: ClientContext,
  body: T,
  options?: number | { timeoutMs?: number; idempotencyKey?: string },
): Promise<DatabasesReplyFor<T>> {
  const timeoutMs = typeof options === 'number' ? options : options?.timeoutMs;
  const idempotencyKey = typeof options === 'number' ? undefined : options?.idempotencyKey;
  const extra = idempotencyKey !== undefined ? { 'Idempotency-Key': idempotencyKey } : undefined;
  const headers = appHeaders(ctx, extra);
  const res = await ctx.transport.send('POST', DATABASES_PATH, { body, headers, timeoutMs });
  if (res.status !== 200 && res.status !== 202) {
    throw appApiFailure(res.status, res.body, res.retryAfter);
  }
  if (!isObject(res.body)) {
    throw new UnexpectedResponseError(
      'app API databases returned a reply that is not an object',
      res.status,
      res.body,
    );
  }
  return res.body as DatabasesReplyFor<T>;
}
