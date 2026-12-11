/**
 * The LastDB runtime app client facade.
 *
 * Wraps the node's Unix-socket data plane. `read`, `write`, `appBind`, `changes`,
 * `databases`, and `mailbox` call the app API (`/v1`). The other methods are
 * owner-socket operations that are not record calls: version, identity, schemas,
 * databases, and the status of a write that waits.
 */

import { existsSync, realpathSync } from 'node:fs';
import { executeMailbox, type MailboxReply, type MailboxRequest } from './mailbox.js';
import { basename, dirname } from 'node:path';

import { LASTDB_SDK_API_VERSION } from './apiVersion.generated.js';
import { executeAppBind, executeAppChanges, executeAppDatabases, executeAppRead, executeAppWrite } from './appApi.js';
import type { DatabasesReplyFor } from './appApi.js';
import type {
  AppBindExtensionReply,
  AppBindExtensionRequest,
  ChangesReply,
  ChangesRequest,
  DatabasesRequest,
  ReadItem,
  ReadResult,
  WriteItem,
  WritePending,
  WriteResult,
} from './appApi.generated.js';
import {
  databaseScope,
  executeCreateDatabase,
  executeListDatabases,
  type ClientContext,
  type CreateDatabaseRequest,
  type ListedDatabase,
} from './databases.js';
import { TransportError } from './errors.js';
import {
  executeAutoIdentity,
  executeGetSchema,
  executeListSchemas,
  executeRequireApiVersion,
  executeResolveSchema,
  executeVersion,
  type AutoIdentityResult,
  type LoadedSchema,
  type SchemaDescriptor,
} from './schemaOps.js';
import {
  openDiscoveredSocket,
  udsTransport,
  withoutDefaultHeader,
  type Transport,
} from './transport.js';
import { executeWriteStatus } from './writeStatus.js';
import type * as Types from './types.js';

/** Attach `X-LastDB-Client` unless the caller already provided one. */
function buildClientHeaders(
  appId: string,
  clientId?: string,
  defaultHeaders?: Record<string, string>,
): Record<string, string> {
  const headers: Record<string, string> = { ...(defaultHeaders ?? {}) };
  if (!Object.keys(headers).some((k) => k.toLowerCase() === 'x-lastdb-client')) {
    const label = (clientId ?? appId).trim();
    if (label.length > 0) headers['X-LastDB-Client'] = label;
  }
  return headers;
}

const EXPLICIT_APP_HEADER_TRANSPORTS = new WeakSet<Transport>();

function hasAppHeader(headers?: Record<string, string>): boolean {
  return (
    headers !== undefined &&
    Object.keys(headers).some((k) => k.toLowerCase() === 'x-lastdb-app')
  );
}

function socketPathFromTarget(target: string): string {
  return target.startsWith('unix:') ? target.slice('unix:'.length) : target;
}

function resolveSocketTarget(socketPath: string): string {
  try {
    return realpathSync(socketPath);
  } catch {
    return socketPath;
  }
}

/** True for a per-app or launcher-bound capability socket (`.../lastdb-app-<id>/<N>` or `.../lastdb-launched-<id>/<N>`). */
function isBoundAppSocketPath(socketPath: string): boolean {
  const resolved = resolveSocketTarget(socketPath);
  const name = basename(resolved);
  const dir = basename(dirname(resolved));
  return (dir.startsWith('lastdb-app-') || dir.startsWith('lastdb-launched-')) && /^\d+$/.test(name);
}

/** True for the shared app socket (`apps.sock`) or a bound capability socket (`.../lastdb-app-<id>/<N>` or `.../lastdb-launched-<id>/<N>`). */
function isAppSocketPath(socketPath: string): boolean {
  const resolved = resolveSocketTarget(socketPath);
  return basename(resolved) === 'apps.sock' || isBoundAppSocketPath(resolved);
}

/** Connect to a LastDB node over its Unix-domain socket and verify protocol compatibility. */
export async function connect<DatabaseId extends string | undefined = undefined>(
  options: Types.ConnectOptions<DatabaseId>,
): Promise<LastDbClient<DatabaseId>> {
  const defaultHeaders = buildClientHeaders(options.appId, options.clientId, options.defaultHeaders);
  const transport: Transport = options.socketPath
    ? udsTransport(options.socketPath, defaultHeaders, { timeoutMs: options.timeoutMs })
    : openDiscoveredSocket({ defaultHeaders, timeoutMs: options.timeoutMs });
  if (hasAppHeader(options.defaultHeaders)) {
    EXPLICIT_APP_HEADER_TRANSPORTS.add(transport);
  }

  const client = new LastDbClient<DatabaseId>(options.appId, transport, {
    databaseId: options.databaseId,
    hasExplicitSocketPath: Boolean(options.socketPath),
  });
  const resolvedSocketPath = options.socketPath ?? socketPathFromTarget(transport.target);
  const skipVersionCheck =
    Boolean(process.env.LASTDB_APP?.trim() || process.env.LASTDB_APP_ID?.trim()) ||
    isAppSocketPath(resolvedSocketPath);
  const required = options.requireApiVersion ?? (skipVersionCheck ? 0 : LASTDB_SDK_API_VERSION);
  if (required > 0) {
    await client.requireApiVersion(required, options.appLabel ?? options.appId);
  }
  return client;
}

/** Behavior switches for {@link LastDbClient} (set via `ConnectOptions` or `ownerClient`). */
export interface LastDbClientOptions<DatabaseId extends string | undefined = undefined> {
  /** The database ID or local alias this client reads and writes. Omit for the default database. */
  databaseId?: DatabaseId;
  /** Set when the caller chose the socket path, rather than the SDK discovering it. */
  hasExplicitSocketPath?: boolean;
  /** Set when the caller chose the app id explicitly. */
  hasExplicitAppId?: boolean;
}

/** A connected LastDB app client. Construct via {@link connect} or `ownerClient`. */
export class LastDbClient<DatabaseId extends string | undefined = undefined> {
  /** The database this client is scoped to, or `undefined` for the default database. */
  readonly databaseId: DatabaseId;
  private readonly context: ClientContext;

  constructor(
    /** The app id this client acts as. */
    readonly appId: string,
    private readonly baseTransport: Transport,
    options: LastDbClientOptions<DatabaseId> = {},
  ) {
    this.databaseId = options.databaseId as DatabaseId;
    const socketPath = socketPathFromTarget(baseTransport.target);
    this.context = {
      appId,
      transport: baseTransport,
      databasePath: databaseScope(options.databaseId),
      isAppSocket: isAppSocketPath(socketPath),
      isBoundAppSocket: isBoundAppSocketPath(socketPath),
      hasExplicitSocketPath: options.hasExplicitSocketPath ?? false,
      hasExplicitAppHeader: EXPLICIT_APP_HEADER_TRANSPORTS.has(baseTransport),
      hasExplicitAppId: options.hasExplicitAppId ?? false,
    };
  }

  /** Where this client is pointed (for diagnostics). */
  get target(): string {
    return this.context.transport.target;
  }

  /** `GET /api/version` — client↔node compatibility handshake (served on `owner.sock` and bound per-app capability sockets `/tmp/lastdb-app-<uuid>/<N>`, not shared `apps.sock`). */
  version(): Promise<Types.NodeVersion> {
    return executeVersion(this.context);
  }

  /** Refuse to proceed against a node whose `api_version` is below `required`. */
  requireApiVersion(required: number, appLabel?: string): Promise<Types.NodeVersion> {
    return executeRequireApiVersion(this.context, required, appLabel);
  }

  /** `GET /api/system/auto-identity` — resolve the local owner identity. */
  autoIdentity(): Promise<AutoIdentityResult> {
    return executeAutoIdentity(this.context);
  }

  /**
   * The `write_status` action: what became of a write that answered `pending`, on the
   * selected database (the default one when none is selected).
   */
  getWriteStatus(mutationId: string): Promise<Types.WriteStatus> {
    return executeWriteStatus(this.context, mutationId);
  }

  /**
   * `POST /v1/read` — one result per read, in order.
   * A per-item error is returned, not thrown. Does not use this client's `/api` database path.
   */
  read(reads: readonly ReadItem[]): Promise<ReadResult[]> {
    return executeAppRead(this.context, reads);
  }

  /**
   * `POST /v1/write` — the one write call. The node does what the grants of the database let
   * its key do: `applied` (the list is on disk) or `pending` (one mutation, signed as a
   * proposal for a node that may decide it). Check `status`. `idempotencyKey`, a lowercase
   * UUID, names the proposal: a retry with the same key and body finds the one already signed.
   */
  write(
    mutations: readonly WriteItem[],
    options?: { idempotencyKey?: string },
  ): Promise<WriteResult | WritePending> {
    return executeAppWrite(this.context, mutations, options?.idempotencyKey);
  }

  /** `POST /v1/x/changes` — changed record keys after a saved position. */
  changes(options: ChangesRequest = {}): Promise<ChangesReply> {
    return executeAppChanges(this.context, options);
  }

  /** `POST /v1/x/app_bind` — bind a capability socket for a registered app. */
  appBind(request: AppBindExtensionRequest): Promise<AppBindExtensionReply> {
    return executeAppBind(this.context, request);
  }

  /** Generic app-scoped sealed messaging. Requires the mailbox extension. */
  mailbox(request: MailboxRequest): Promise<MailboxReply> {
    return executeMailbox(this.context, request);
  }

  /**
   * `POST /v1/x/databases` — one databases action.
   * The reply is the owner route's JSON.
   * On the app socket this call sends `X-LastDB-App` from `LASTDB_APP` (falling back to `appId`).
   * On the owner socket `X-LastDB-App` is omitted unless `LASTDB_APP` or `defaultHeaders` sets it.
   * `declare_schema` may set `app_id` to the schema namespace. Omit it on the app socket to use the calling app.
   */
  databases<T extends DatabasesRequest>(
    body: T,
    options?: number | { timeoutMs?: number; idempotencyKey?: string },
  ): Promise<DatabasesReplyFor<T>> {
    return executeAppDatabases(this.context, body, options);
  }

  /** List schemas loaded on the selected database (`POST /v1/x/databases` `schemas` on app sockets; `GET /api/schemas` on owner sockets). */
  listSchemas(): Promise<LoadedSchema[]> {
    return executeListSchemas(this.context);
  }

  /** Fetch a single loaded schema entry, or `null` when absent (`POST /v1/x/databases` `schemas` on app sockets; `GET /api/schema/<name>` on owner sockets). */
  getSchema(schemaName: string): Promise<LoadedSchema | null> {
    return executeGetSchema(this.context, schemaName);
  }

  /** Resolve an app-owned schema descriptor against `listSchemas()`. */
  resolveSchema(descriptor: SchemaDescriptor): Promise<LoadedSchema | null> {
    return executeResolveSchema(this.context, descriptor);
  }

  /** List personal, owned, and received shared databases (`POST /v1/x/databases` `list` on app sockets; `GET /api/databases` on owner sockets). */
  listDatabases(): Promise<ListedDatabase[]> {
    return executeListDatabases(this.context);
  }

  /** Create or join an owned database on this node (`POST /v1/x/databases` `create` on app sockets; `POST /api/databases` on owner sockets). */
  createDatabase(
    request: CreateDatabaseRequest,
    options?: { idempotencyKey?: string },
  ): Promise<ListedDatabase> {
    return executeCreateDatabase(this.context, request, options);
  }

  /**
   * Return a client that sends `appId` in `X-LastDB-App` (or omits it when empty),
   * overriding `LASTDB_APP` and `LASTDB_APP_ID`, without mutating `this`.
   */
  withAppId(appId: string): LastDbClient<DatabaseId> {
    const transport = withoutDefaultHeader(this.baseTransport, 'x-lastdb-app');
    return new LastDbClient(appId, transport, {
      databaseId: this.databaseId,
      hasExplicitSocketPath: this.context.hasExplicitSocketPath,
      hasExplicitAppId: true,
    });
  }

  /**
   * Return a client bound to `databaseId` without mutating `this`.
   * Schema list, schema get, and `getWriteStatus` use it.
   * `read`, `write`, and `changes` do not: name `database` on each item.
   */
  select(databaseId: string): LastDbClient<string> {
    return new LastDbClient(this.appId, this.baseTransport, {
      databaseId,
      hasExplicitSocketPath: this.context.hasExplicitSocketPath,
      hasExplicitAppId: this.context.hasExplicitAppId,
    });
  }
}

/** Options for {@link ownerClient}. */
export interface OwnerClientOptions<DatabaseId extends string | undefined = undefined> {
  /** Canonical app id this client acts as. */
  appId: string;
  /** Database ID or local alias. Omit for the personal default. */
  databaseId?: DatabaseId;
  /** Best-effort client label (`X-LastDB-Client`). Defaults to `appId`. */
  clientId?: string;
  /** Control-socket path. The file must exist. */
  socketPath: string;
  /** Headers attached to every request this client sends (per-call headers win). */
  defaultHeaders?: Record<string, string>;
  /** Per-request transport timeout in milliseconds (defaults to 30_000). */
  timeoutMs?: number;
}

/** Build a {@link LastDbClient} synchronously against an existing Unix-domain socket. */
export function ownerClient<DatabaseId extends string | undefined = undefined>(
  options: OwnerClientOptions<DatabaseId>,
): LastDbClient<DatabaseId> {
  const { socketPath, timeoutMs } = options;
  if (socketPath.length === 0 || !existsSync(socketPath)) {
    throw new TransportError(
      `ownerClient requires a socketPath whose file exists, got '${socketPath}'`,
      'connect',
    );
  }
  const headers = buildClientHeaders(options.appId, options.clientId, options.defaultHeaders);
  const transport = udsTransport(socketPath, headers, { timeoutMs });
  if (hasAppHeader(options.defaultHeaders)) {
    EXPLICIT_APP_HEADER_TRANSPORTS.add(transport);
  }
  return new LastDbClient(options.appId, transport, {
    databaseId: options.databaseId,
    hasExplicitSocketPath: true,
  });
}
