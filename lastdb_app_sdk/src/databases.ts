/**
 * Canonical API routes, database-scope path builders, and database catalog
 * and creation across owner and app sockets.
 */

import { executeAppDatabases } from './appApi.js';
import type { DatabasesCreateRequest } from './appApi.generated.js';
import { RequestRejectedError, UnexpectedResponseError } from './errors.js';
import { isObject, sendJsonObject } from './responseParsers.js';
import type { Transport } from './transport.js';

/** Canonical LastDB runtime API route strings used by the SDK. */
export const LASTDB_API_ROUTES = {
  autoIdentity: '/api/system/auto-identity',
  schemas: '/api/schemas',
  /** Single schema lookup prefix (`/api/schema/<encoded-name>`). */
  schemaPrefix: '/api/schema',
  /** Owner socket database catalog and create endpoint. */
  databases: '/api/databases',
  /** Owner socket open-material acceptance endpoint. */
  databasesAccept: '/api/databases/accept',
  /** The client↔node compatibility handshake. */
  version: '/api/version',
} as const;

/** Shared runtime context passed to domain operation modules. */
export interface ClientContext {
  readonly appId: string;
  readonly transport: Transport;
  readonly databasePath: string | null;
  readonly isAppSocket?: boolean;
  readonly isBoundAppSocket?: boolean;
  readonly hasExplicitSocketPath?: boolean;
  readonly hasExplicitAppHeader?: boolean;
  readonly hasExplicitAppId?: boolean;
}

const DATABASE_SELECTOR_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;

/** True when `value` matches `lastdbd`'s `valid_selector` grammar (`[A-Za-z0-9_-]{1,64}`). */
function isValidDatabaseSelector(value: string): boolean {
  return DATABASE_SELECTOR_PATTERN.test(value);
}

/** Validate a database ID or alias against `lastdbd`'s selector grammar. */
export function validateDatabaseSelector(databaseId: string): string {
  if (!isValidDatabaseSelector(databaseId)) {
    throw new RequestRejectedError('database_id', 'Invalid LastDB database ID or alias');
  }
  return databaseId;
}

/** Path prefix (`/api/databases/<selector>`) for a selected database, or `null` for the personal default. */
export function databaseScope(databaseId: string | undefined): string | null {
  return databaseId === undefined
    ? null
    : `${LASTDB_API_ROUTES.databases}/${validateDatabaseSelector(databaseId)}`;
}

/** Extract the validated database selector from a `databaseScope` path, or `undefined` for default. */
export function selectedDatabase(scope: string | null): string | undefined {
  if (scope === null) return undefined;
  const prefix = `${LASTDB_API_ROUTES.databases}/`;
  if (!scope.startsWith(prefix)) {
    throw new RequestRejectedError('invalid_request', 'invalid database selector scope');
  }
  return validateDatabaseSelector(scope.slice(prefix.length));
}

/** Resolve an `/api/*` data route against an optional database scope and query string. */
export function scopedApiPath(
  scope: string | null,
  route: string,
  queryString?: string,
): string {
  const base =
    scope === null
      ? route
      : `${scope}${route.startsWith('/api/') ? route.slice('/api'.length) : route}`;
  return queryString && queryString.length > 0 ? `${base}?${queryString}` : base;
}

/** Build the single-schema metadata route (`/api/schema/<encoded>` or scoped equivalent). */
export function schemaRoute(scope: string | null, schemaName: string): string {
  const trimmed = schemaName.trim();
  if (trimmed.length === 0) {
    throw new RequestRejectedError('invalid_request', 'schema name must not be empty');
  }
  return scopedApiPath(
    scope,
    `${LASTDB_API_ROUTES.schemaPrefix}/${encodeURIComponent(trimmed)}`,
  );
}

const UUID_HYPHENATED =
  /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
const UUID_SIMPLE = /^[0-9a-fA-F]{32}$/;

/**
 * What this node's key may do in a database now. Each field is one answer of the
 * admission function, from the birth and the grants the database holds.
 */
export interface DatabasePermissions {
  /** The key may read records. */
  read: boolean;
  /** The key may write records directly on its own stream. */
  write: boolean;
  /** The key may propose a change for the publisher to decide. */
  propose: boolean;
  /** The key may attach files to records. */
  attach_files: boolean;
  /** The key may sign grants and member removals. */
  grant: boolean;
  /** The key holds the `snapshot` permission. */
  snapshot: boolean;
  /** The key holds the `cleanup` permission. */
  cleanup: boolean;
}

/** The result of one upload attempt: the relay accepted it (`confirmed`), refused it with HTTP 401 or 403 (`refused`), or it was not confirmed and will be retried (`unconfirmed`). */
export type PublishOutcome = 'confirmed' | 'refused' | 'unconfirmed';

/** The last time this process tried to upload a received database's log. */
export interface PublishAttempt {
  /** When the attempt happened, as RFC 3339 UTC with second precision. */
  at: string;
  /** How the attempt ended. */
  outcome: PublishOutcome;
  /** The relay's HTTP status, a string if the attempt stopped before an answer (such as `no_credentials`), or `null`. */
  status: number | string | null;
}

/** The upload state of a received database. */
export interface ReceivedPublish {
  /** How many signed entries the relay has not acknowledged yet, or `null` until this process has counted them. */
  pending: number | null;
  /** The last upload attempt, or `null` if this process has made none. */
  lastAttempt: PublishAttempt | null;
}

/** One row from `GET /api/databases`: one database of this node. */
export interface ListedDatabase {
  /** The database id. */
  id: string;
  /** The local name of the database, or `null` if it has none. */
  name: string | null;
  /** `ready` when this node holds the signed birth of the database, `restoring` otherwise. */
  state: string;
  /** True for the one database a call reaches when it names none. */
  default?: boolean;
  /** What this node's key may do in the database. Absent while its store is not open. */
  may?: DatabasePermissions;
  /** The role the grants give this node's key, when they give one. */
  role?: 'read' | 'submit' | 'write';
  /** Upload state. Present for a received database only. */
  publish?: ReceivedPublish;
  /** The publisher of the database, when the node reports one. */
  publisher?: string;
  /** The snapshot field the node reports for the database, or `null`. */
  snapshot?: string | null;
}

/** Body of `POST /api/databases`. */
export interface CreateDatabaseRequest {
  name: string;
  /** Join a database another device of this owner created (64-hex id). Its birth comes from the relay. */
  databaseId?: string;
}

/** `GET /api/databases` on the owner socket. */
export async function listNodeDatabases(
  transport: Transport,
  appId = 'lastdb-sdk',
): Promise<ListedDatabase[]> {
  const body = await sendJsonObject(transport, 'GET', LASTDB_API_ROUTES.databases, 'database list', appId);
  if (!Array.isArray(body['databases'])) {
    throw new UnexpectedResponseError('database list returned no databases array', 200, body);
  }
  return body['databases'].map(parseListedDatabase);
}

/** `POST /api/databases` on the owner socket. */
export async function createNodeDatabase(
  transport: Transport,
  request: CreateDatabaseRequest,
  appId = 'lastdb-sdk',
  options?: { idempotencyKey?: string },
): Promise<ListedDatabase> {
  const headers =
    options?.idempotencyKey !== undefined
      ? { 'Idempotency-Key': options.idempotencyKey }
      : undefined;
  const body = await sendJsonObject(
    transport,
    'POST',
    LASTDB_API_ROUTES.databases,
    'database create',
    appId,
    headers ? { body: buildCreateBody(request), headers } : { body: buildCreateBody(request) },
  );
  return parseListedDatabase(body['database']);
}

/** List databases via `POST /v1/x/databases` (`action: 'list'`) on app sockets, or `GET /api/databases` on owner sockets. */
export async function executeListDatabases(ctx: ClientContext): Promise<ListedDatabase[]> {
  if (ctx.isAppSocket) {
    const body = await executeAppDatabases(ctx, { action: 'list' });
    if (!Array.isArray(body['databases'])) {
      throw new UnexpectedResponseError('database list returned no databases array', 200, body);
    }
    return body['databases'].map(parseListedDatabase);
  }
  return listNodeDatabases(ctx.transport, ctx.appId);
}

/** Create a database via `POST /v1/x/databases` (`action: 'create'`) on app sockets, or `POST /api/databases` on owner sockets. */
export async function executeCreateDatabase(
  ctx: ClientContext,
  request: CreateDatabaseRequest,
  options?: { idempotencyKey?: string },
): Promise<ListedDatabase> {
  if (ctx.isAppSocket) {
    const validated = buildCreateBody(request);
    const appReq: DatabasesCreateRequest =
      validated.databaseId !== undefined
        ? { action: 'create', name: validated.name, databaseId: validated.databaseId }
        : { action: 'create', name: validated.name };
    const body = await executeAppDatabases(
      ctx,
      appReq,
      options?.idempotencyKey !== undefined ? { idempotencyKey: options.idempotencyKey } : undefined,
    );
    return parseListedDatabase(body['database']);
  }
  return createNodeDatabase(ctx.transport, request, ctx.appId, options);
}

function buildCreateBody(request: CreateDatabaseRequest): CreateDatabaseRequest {
  const name = request.name;
  if (!isValidDatabaseSelector(name) || name.toLowerCase() === 'personal' || isUuidName(name)) {
    throw new RequestRejectedError('invalid_request', 'invalid database name');
  }
  const body: CreateDatabaseRequest = { name };
  if (request.databaseId !== undefined) {
    if (!/^[0-9a-f]{64}$/.test(request.databaseId)) {
      throw new RequestRejectedError('invalid_request', 'databaseId is a 64-hex database id');
    }
    body.databaseId = request.databaseId;
  }
  return body;
}

function isUuidName(value: string): boolean {
  return UUID_HYPHENATED.test(value) || UUID_SIMPLE.test(value);
}

function parseListedDatabase(value: unknown): ListedDatabase {
  if (!isObject(value) || typeof value['id'] !== 'string' || value['id'].length === 0) {
    throw new UnexpectedResponseError('database list returned a row with no id', 200, value);
  }
  const name = value['name'];
  if (!(name === null || typeof name === 'string')) {
    throw new UnexpectedResponseError('database list returned a row with no name', 200, value);
  }
  if (typeof value['state'] !== 'string') {
    throw new UnexpectedResponseError('database list returned a row with no state', 200, value);
  }
  const listed: ListedDatabase = {
    id: value['id'],
    name,
    state: value['state'],
  };
  if (typeof value['publisher'] === 'string') {
    listed.publisher = value['publisher'];
  }
  if (typeof value['default'] === 'boolean') {
    listed.default = value['default'];
  }
  if (value['may'] !== undefined) {
    listed.may = parseDatabasePermissions(value['may']);
  }
  const role = value['role'];
  if (role === 'read' || role === 'submit' || role === 'write') {
    listed.role = role;
  }
  if (value['publish'] !== undefined) {
    listed.publish = parseReceivedPublish(value['publish']);
  }
  if (value['snapshot'] === null || typeof value['snapshot'] === 'string') {
    listed.snapshot = value['snapshot'];
  }
  return listed;
}

function parseReceivedPublish(value: unknown): ReceivedPublish {
  if (!isObject(value)) {
    throw new UnexpectedResponseError(
      'database list returned an invalid publish state',
      200,
      value,
    );
  }
  const pending = value['pending'];
  if (
    pending !== null &&
    (typeof pending !== 'number' || !Number.isInteger(pending) || pending < 0)
  ) {
    throw new UnexpectedResponseError(
      'database list returned an invalid publish state',
      200,
      value,
    );
  }
  const last = value['lastAttempt'];
  if (last === null) {
    return { pending, lastAttempt: null };
  }
  if (!isObject(last)) {
    throw new UnexpectedResponseError(
      'database list returned an invalid publish attempt',
      200,
      value,
    );
  }
  const at = last['at'];
  const outcome = last['outcome'];
  const status = last['status'];
  if (typeof at !== 'string' || !publishOutcome(outcome) || !publishStatus(status)) {
    throw new UnexpectedResponseError(
      'database list returned an invalid publish attempt',
      200,
      value,
    );
  }
  return { pending, lastAttempt: { at, outcome, status } };
}

function publishStatus(value: unknown): value is number | string | null {
  return value === null || typeof value === 'string' || (typeof value === 'number' && Number.isInteger(value));
}

function publishOutcome(value: unknown): value is PublishOutcome {
  return value === 'confirmed' || value === 'refused' || value === 'unconfirmed';
}

const PERMISSIONS = [
  'read',
  'write',
  'propose',
  'attach_files',
  'grant',
  'snapshot',
  'cleanup',
] as const;

function parseDatabasePermissions(value: unknown): DatabasePermissions {
  if (!isObject(value) || !PERMISSIONS.every((name) => typeof value[name] === 'boolean')) {
    throw new UnexpectedResponseError('database list returned invalid permissions', 200, null);
  }
  const may = (name: (typeof PERMISSIONS)[number]): boolean => value[name] === true;
  return {
    read: may('read'),
    write: may('write'),
    propose: may('propose'),
    attach_files: may('attach_files'),
    grant: may('grant'),
    snapshot: may('snapshot'),
    cleanup: may('cleanup'),
  };
}
