/**
 * The LastDB app client.
 *
 * Every call goes through one contract route (`call.ts`): the request and reply types, the
 * method and the path are generated from the OpenAPI documents. `read`, `write`, `appBind`,
 * `changes`, `databases` and `mailbox` are the app API. The schema and database helpers are
 * `databases` actions. `version` and `autoIdentity` are owner-socket routes; `call` reaches
 * any route by its operation id.
 */

import { existsSync, realpathSync } from 'node:fs';
import { basename, dirname } from 'node:path';

import { actionReplySchema, callRoute, type ActionReply, type CallOptions } from './call.js';
import {
  LASTDB_API_VERSION,
  LASTDB_APP_API_VERSION,
  type AppBindExtensionReply,
  type AppBindExtensionRequest,
  type AutoIdentityReply,
  type ChangesReply,
  type ChangesRequest,
  type DatabasesCreateRequest,
  type DatabasesListItem,
  type DatabasesRequest,
  type DatabasesStatusReply,
  type MailboxRequest,
  type OperationId,
  type ReadItem,
  type ReadResult,
  type RouteTypes,
  type SchemaListRow,
  type VersionReply,
  type WriteItem,
  type WritePending,
  type WriteResult,
} from './contract.generated.js';
import { TransportError, UnexpectedResponseError, VersionMismatchError } from './errors.js';
import { openDiscoveredSocket, udsTransport, withoutDefaultHeader, type Transport } from './transport.js';

/** Connection options. */
export interface ConnectOptions<DatabaseId extends string | undefined = undefined> {
  /** The app id this client acts as. */
  appId: string;
  /** Unix socket path. Omit to use `LASTDB_SOCKET_PATH`, else the owner socket in `LASTDB_HOME` (default `~/.lastdb`). */
  socketPath?: string;
  /** Database id or local alias the schema and database helpers use. Omit for the default database. */
  databaseId?: DatabaseId;
  /** Headers attached to every request (per-call headers win). */
  defaultHeaders?: Record<string, string>;
  /** Client label (`X-LastDB-Client`). Defaults to `appId`. */
  clientId?: string;
  /** Per-request transport timeout in milliseconds (default 30_000). */
  timeoutMs?: number;
}

/** Options for {@link ownerClient}. */
export interface OwnerClientOptions<DatabaseId extends string | undefined = undefined>
  extends ConnectOptions<DatabaseId> {
  /** Socket path. The file must exist. */
  socketPath: string;
}

/** Find an app-owned schema by its owner, its descriptive name and, when given, its exact field set. */
export interface SchemaDescriptor {
  /** The id of the app that owns the schema. */
  ownerAppId: string;
  /** The descriptive name the owning app gave the schema. */
  descriptiveName: string;
  /** The field names the schema must have, when given. */
  fields?: readonly string[];
}

/** The fields of a `create` action other than `action`. */
export type CreateDatabaseInput = Omit<DatabasesCreateRequest, 'action'>;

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

function hasAppHeader(headers?: Record<string, string>): boolean {
  return headers !== undefined && Object.keys(headers).some((k) => k.toLowerCase() === 'x-lastdb-app');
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
  const dir = basename(dirname(resolved));
  return (dir.startsWith('lastdb-app-') || dir.startsWith('lastdb-launched-')) && /^\d+$/.test(basename(resolved));
}

/** True for the shared app socket (`apps.sock`) or a bound capability socket. */
function isAppSocketPath(socketPath: string): boolean {
  return basename(resolveSocketTarget(socketPath)) === 'apps.sock' || isBoundAppSocketPath(socketPath);
}

/** Connect to a node and, on a socket that serves `GET /api/version`, check that its versions match this SDK exactly. */
export async function connect<DatabaseId extends string | undefined = undefined>(
  options: ConnectOptions<DatabaseId>,
): Promise<LastDbClient<DatabaseId>> {
  const defaultHeaders = buildClientHeaders(options.appId, options.clientId, options.defaultHeaders);
  const transport = options.socketPath
    ? udsTransport(options.socketPath, defaultHeaders, { timeoutMs: options.timeoutMs })
    : openDiscoveredSocket({ defaultHeaders, timeoutMs: options.timeoutMs });
  const client = new LastDbClient<DatabaseId>(options.appId, transport, {
    databaseId: options.databaseId,
    hasExplicitSocketPath: Boolean(options.socketPath),
    hasExplicitAppHeader: hasAppHeader(options.defaultHeaders),
  });
  // The shared app socket does not serve /api/version, and a launched app trusts its launcher.
  const launched = Boolean(process.env.LASTDB_APP?.trim());
  const socketPath = options.socketPath ?? socketPathFromTarget(transport.target);
  if (!launched && !isAppSocketPath(socketPath)) await client.checkVersion();
  return client;
}

/** Build a client against an existing socket without a version check. */
export function ownerClient<DatabaseId extends string | undefined = undefined>(
  options: OwnerClientOptions<DatabaseId>,
): LastDbClient<DatabaseId> {
  const { socketPath, timeoutMs } = options;
  if (socketPath.length === 0 || !existsSync(socketPath)) {
    throw new TransportError(`ownerClient requires a socketPath whose file exists, got '${socketPath}'`, 'connect');
  }
  const headers = buildClientHeaders(options.appId, options.clientId, options.defaultHeaders);
  return new LastDbClient(options.appId, udsTransport(socketPath, headers, { timeoutMs }), {
    databaseId: options.databaseId,
    hasExplicitSocketPath: true,
    hasExplicitAppHeader: hasAppHeader(options.defaultHeaders),
  });
}

/** Behavior switches for {@link LastDbClient}. */
export interface LastDbClientOptions<DatabaseId extends string | undefined = undefined> {
  /** The database the schema and database helpers use. Omit for the default database. */
  databaseId?: DatabaseId;
  /** Set when the caller chose the socket path. */
  hasExplicitSocketPath?: boolean;
  /** Set when the caller chose the app id with {@link LastDbClient.withAppId}. */
  hasExplicitAppId?: boolean;
  /** Set when the default headers already carry `X-LastDB-App`. */
  hasExplicitAppHeader?: boolean;
}

/** A connected LastDB client. Construct with {@link connect} or {@link ownerClient}. */
export class LastDbClient<DatabaseId extends string | undefined = undefined> {
  /** The database the schema and database helpers use, or `undefined` for the default one. */
  readonly databaseId: DatabaseId;
  private readonly isAppSocket: boolean;
  private readonly isBoundAppSocket: boolean;

  constructor(
    /** The app id this client acts as. */
    readonly appId: string,
    private readonly transport: Transport,
    private readonly options: LastDbClientOptions<DatabaseId> = {},
  ) {
    this.databaseId = options.databaseId as DatabaseId;
    const socketPath = socketPathFromTarget(transport.target);
    this.isAppSocket = isAppSocketPath(socketPath);
    this.isBoundAppSocket = isBoundAppSocketPath(socketPath);
  }

  /** Where this client is pointed (for diagnostics). */
  get target(): string {
    return this.transport.target;
  }

  /** The `X-LastDB-App` value for an app API call, or `''` to send none. */
  private appHeader(): string {
    const own = this.appId.trim();
    if (this.options.hasExplicitAppId) return own;
    if (this.options.hasExplicitAppHeader) return '';
    const launched = process.env.LASTDB_APP?.trim() ?? '';
    if (this.options.hasExplicitSocketPath && this.isBoundAppSocket && own.length > 0 && own !== launched) return own;
    return launched || (this.isAppSocket ? own : '');
  }

  /**
   * Call any contract route by operation id. The request is checked against its schema
   * before it is sent and the reply against the schema of its status.
   */
  call<Op extends OperationId>(
    op: Op,
    request: RouteTypes[Op]['request'],
    params: RouteTypes[Op]['params'],
    options: CallOptions = {},
  ): Promise<RouteTypes[Op]['reply']> {
    return callRoute(this.transport, op, request, params, options);
  }

  private appCall<Op extends OperationId>(
    op: Op,
    request: RouteTypes[Op]['request'],
    extra: Record<string, string> = {},
    timeoutMs?: number,
    replySchema?: string,
  ): Promise<RouteTypes[Op]['reply']> {
    const app = this.appHeader();
    const headers = app ? { ...extra, 'X-LastDB-App': app } : extra;
    const options: CallOptions = { headers };
    if (timeoutMs !== undefined) options.timeoutMs = timeoutMs;
    return callRoute(this.transport, op, request, {} as RouteTypes[Op]['params'], options, replySchema);
  }

  /** `GET /api/version`. Served on the owner socket and on bound capability sockets. */
  version(): Promise<VersionReply> {
    return this.call('version', undefined, {});
  }

  /** Refuse a node whose `api_version` or `app_api_version` is not exactly this SDK's. */
  async checkVersion(): Promise<VersionReply> {
    const node = await this.version();
    if (node.api_version !== LASTDB_API_VERSION) {
      throw new VersionMismatchError('api_version', LASTDB_API_VERSION, node.api_version, node.build);
    }
    if (node.app_api_version !== LASTDB_APP_API_VERSION) {
      throw new VersionMismatchError('app_api_version', LASTDB_APP_API_VERSION, node.app_api_version, node.build);
    }
    return node;
  }

  /** `GET /api/system/auto-identity`: the node's user id, user hash and public key. */
  autoIdentity(): Promise<AutoIdentityReply> {
    return this.call('systemAutoIdentity', undefined, {});
  }

  /** `POST /v1/read`: one result per read, in order. A failed item is a result, not a throw. */
  async read(reads: readonly ReadItem[]): Promise<ReadResult[]> {
    const reply = await this.appCall('read', { reads: [...reads] });
    if (reply.results.length !== reads.length) {
      throw new UnexpectedResponseError(`read returned ${reply.results.length} results for ${reads.length} reads`, 200, reply);
    }
    return reply.results;
  }

  /**
   * `POST /v1/write`: `applied` (the list is on disk) or `pending` (one mutation signed as a
   * proposal). `idempotencyKey`, a lowercase UUID, names the proposal so a retry finds it.
   */
  write(mutations: readonly WriteItem[], options: { idempotencyKey?: string } = {}): Promise<WriteResult | WritePending> {
    const extra: Record<string, string> = {};
    if (options.idempotencyKey !== undefined) extra['Idempotency-Key'] = options.idempotencyKey;
    return this.appCall('write', { mutations: [...mutations] }, extra);
  }

  /** `POST /v1/x/changes`: changed record keys after a saved position. */
  changes(request: ChangesRequest = {}): Promise<ChangesReply> {
    return this.appCall('changes', request);
  }

  /** `POST /v1/x/app_bind`: bind a capability socket for a registered app. */
  appBind(request: AppBindExtensionRequest): Promise<AppBindExtensionReply> {
    return this.appCall('app_bind', request, { 'X-LastDB-Consumer-Pid': String(process.pid) });
  }

  /** `POST /v1/x/mailbox`: one mailbox action. The reply is that action's reply type. */
  async mailbox<T extends MailboxRequest>(request: T): Promise<ActionReply<'mailbox', T['action']>> {
    const reply = await this.appCall('mailbox', request, {}, undefined, actionReplySchema('mailbox', request.action));
    return reply as ActionReply<'mailbox', T['action']>;
  }

  /** `POST /v1/x/databases`: one databases action. The reply is that action's reply type. */
  async databases<T extends DatabasesRequest>(
    request: T,
    options: { timeoutMs?: number; idempotencyKey?: string } = {},
  ): Promise<ActionReply<'databases', T['action']>> {
    const extra: Record<string, string> = {};
    if (options.idempotencyKey !== undefined) extra['Idempotency-Key'] = options.idempotencyKey;
    const schema = actionReplySchema('databases', request.action);
    const reply = await this.appCall('databases', request, extra, options.timeoutMs, schema);
    return reply as ActionReply<'databases', T['action']>;
  }

  /** The schemas loaded on this client's database (`databases` action `schemas`). */
  async listSchemas(): Promise<SchemaListRow[]> {
    const reply = await this.databases(
      this.databaseId === undefined ? { action: 'schemas' } : { action: 'schemas', database: this.databaseId },
    );
    return reply.schemas;
  }

  /** The loaded schema with exactly this name, or `null`. */
  async getSchema(name: string): Promise<SchemaListRow | null> {
    return (await this.listSchemas()).find((schema) => schema.name === name) ?? null;
  }

  /** The one loaded schema that matches `descriptor`, or `null`. More than one match throws. */
  async resolveSchema(descriptor: SchemaDescriptor): Promise<SchemaListRow | null> {
    const wanted = descriptor.fields === undefined ? null : [...descriptor.fields].sort().join('\n');
    const matches = (await this.listSchemas()).filter(
      (schema) =>
        schema.owner_app_id === descriptor.ownerAppId &&
        schema.descriptive_name === descriptor.descriptiveName &&
        (wanted === null || [...(schema.fields ?? [])].sort().join('\n') === wanted),
    );
    if (matches.length > 1) {
      throw new UnexpectedResponseError(`schema descriptor matched ${matches.length} loaded schemas`, 200, matches);
    }
    return matches[0] ?? null;
  }

  /** The databases of this node (`databases` action `list`). */
  async listDatabases(): Promise<DatabasesListItem[]> {
    return (await this.databases({ action: 'list' })).databases;
  }

  /** Create or join a database (`databases` action `create`). */
  async createDatabase(input: CreateDatabaseInput, options: { idempotencyKey?: string } = {}): Promise<DatabasesListItem> {
    return (await this.databases({ action: 'create', ...input }, options)).database;
  }

  /** What became of a write that answered `pending`, on this client's database (`databases` action `write_status`). */
  getWriteStatus(mutationId: string): Promise<DatabasesStatusReply> {
    return this.databases(
      this.databaseId === undefined
        ? { action: 'write_status', mutation_id: mutationId }
        : { action: 'write_status', mutation_id: mutationId, database: this.databaseId },
    );
  }

  /** A client that sends `appId` in `X-LastDB-App` (or none when empty), whatever `LASTDB_APP` says. */
  withAppId(appId: string): LastDbClient<DatabaseId> {
    return new LastDbClient(appId, withoutDefaultHeader(this.transport, 'x-lastdb-app'), {
      ...this.options,
      hasExplicitAppId: true,
      hasExplicitAppHeader: false,
    });
  }

  /**
   * A client whose schema and database helpers use `databaseId`. `read`, `write` and
   * `changes` name `database` on each item instead.
   */
  select(databaseId: string): LastDbClient<string> {
    return new LastDbClient(this.appId, this.transport, { ...this.options, databaseId });
  }
}
