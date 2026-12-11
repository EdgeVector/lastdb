/**
 * Node compatibility handshake, owner identity, and schema catalog operations.
 */

import { executeAppDatabases } from './appApi.js';
import type { DatabasesSchemasRequest } from './appApi.generated.js';
import {
  LASTDB_API_ROUTES,
  schemaRoute,
  scopedApiPath,
  selectedDatabase,
  type ClientContext,
} from './databases.js';
import {
  mapDataError,
  NodeTooOldError,
  RequestRejectedError,
  UnexpectedResponseError,
} from './errors.js';
import { isObject, sendJsonObject } from './responseParsers.js';
import type { JsonValue, NodeVersion } from './types.js';

/** One schema entry from `GET /api/schemas`, `GET /api/schema/<name>`, or `databases.schemas`. */
export interface LoadedSchema {
  /** The schema name. */
  name: string;
  /** The schema's identity hash, or `null` if the node sent none. */
  identityHash: string | null;
  /** The descriptive name the owning app gave the schema, or `null`. */
  descriptiveName: string | null;
  /** The id of the app that owns the schema, or `null`. */
  ownerAppId: string | null;
  /** The names of the schema's fields. */
  fields: string[];
}

/** Descriptor used to resolve an app-owned loaded schema from `listSchemas()`. */
export interface SchemaDescriptor {
  /** The id of the app that owns the schema. */
  ownerAppId: string;
  /** The descriptive name the owning app gave the schema. */
  descriptiveName: string;
  /** The field names the schema must have, when given. */
  fields?: readonly string[];
}

/** `GET /api/system/auto-identity` parsed result. */
export type AutoIdentityResult =
  | { provisioned: true; userHash: string; publicKey: string | null; userId: string | null }
  | { provisioned: false; reason: string; next: string | null };

function stringOrNull(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value)
    ? value.filter((field): field is string => typeof field === 'string')
    : [];
}

function nonNegativeIntOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : null;
}

/** Parse a `GET /api/version` 200 body. */
function parseNodeVersion(body: unknown): NodeVersion {
  const b = isObject(body) ? body : {};
  const apiVersion = nonNegativeIntOrNull(b['api_version']);
  if (apiVersion === null) {
    throw new UnexpectedResponseError('version returned no api_version', 200, body);
  }
  const capabilities: Record<string, boolean> = {};
  if (isObject(b['capabilities'])) {
    for (const [k, v] of Object.entries(b['capabilities'])) {
      if (typeof v === 'boolean') capabilities[k] = v;
    }
  }
  const build = b['build'];
  const instanceId = b['instance_id'];
  return {
    apiVersion,
    build: typeof build === 'string' && build.length > 0 ? build : null,
    capabilities,
    extensions: stringArray(b['extensions']),
    instanceId: typeof instanceId === 'string' && instanceId.length > 0 ? instanceId : null,
    minSupportedApiVersion: nonNegativeIntOrNull(b['min_supported_api_version']),
    appApiVersion: nonNegativeIntOrNull(b['app_api_version']),
    minSupportedAppApiVersion: nonNegativeIntOrNull(b['min_supported_app_api_version']),
    currentOutboxFormatVersion: nonNegativeIntOrNull(b['current_outbox_format_version']),
    minSupportedOutboxFormatVersion: nonNegativeIntOrNull(b['min_supported_outbox_format_version']),
  };
}

/** Parse `GET /api/system/auto-identity` success JSON. */
function parseAutoIdentityResponse(body: unknown): AutoIdentityResult {
  const b = isObject(body) ? body : {};
  const userHash = b['user_hash'];
  if (typeof userHash !== 'string' || userHash.length === 0) {
    throw new UnexpectedResponseError(
      'auto-identity returned a provisioned body without user_hash',
      200,
      body,
    );
  }
  return {
    provisioned: true,
    userHash,
    publicKey: stringOrNull(b['public_key']),
    userId: stringOrNull(b['user_id']),
  };
}

function parseLoadedSchema(schema: Record<string, JsonValue>): LoadedSchema {
  const name = stringOrNull(schema['name']) ?? '';
  return {
    name,
    identityHash: stringOrNull(schema['identity_hash']),
    descriptiveName: stringOrNull(schema['descriptive_name']),
    ownerAppId: stringOrNull(schema['owner_app_id']),
    fields: stringArray(schema['fields']),
  };
}

function parseSchemaListResponse(body: unknown): LoadedSchema[] {
  const b = isObject(body) ? body : {};
  const rawSchemas = Array.isArray(b['schemas']) ? b['schemas'] : [];
  return rawSchemas.filter(isObject).map(parseLoadedSchema);
}

function parseGetSchemaResponse(body: unknown): LoadedSchema {
  if (!isObject(body) || !isObject(body['schema'])) {
    throw new UnexpectedResponseError('schema lookup returned no schema object', 200, body);
  }
  return parseLoadedSchema(body['schema']);
}

function sameFieldSet(actual: readonly string[], expected: readonly string[]): boolean {
  if (actual.length !== expected.length) return false;
  const actualSorted = [...actual].sort();
  const expectedSorted = [...expected].sort();
  return actualSorted.every((field, i) => field === expectedSorted[i]);
}

function resolveLoadedSchema(
  schemas: readonly LoadedSchema[],
  descriptor: SchemaDescriptor,
): LoadedSchema | null {
  const matches = schemas.filter((schema) => {
    if (schema.ownerAppId !== descriptor.ownerAppId) return false;
    if (schema.descriptiveName !== descriptor.descriptiveName) return false;
    return descriptor.fields === undefined || sameFieldSet(schema.fields, descriptor.fields);
  });
  if (matches.length === 0) return null;
  if (matches.length > 1) {
    throw new UnexpectedResponseError(
      `schema descriptor matched ${matches.length} loaded schemas`,
      200,
      matches,
    );
  }
  return matches[0] ?? null;
}

function uniqueMatch(matches: readonly LoadedSchema[], requested: string): LoadedSchema | null {
  if (matches.length === 0) return null;
  if (matches.length === 1) return matches[0] ?? null;
  throw new RequestRejectedError(
    'conflict',
    `descriptive_name '${requested}' is ambiguous; pin the schema by canonical name`,
    null,
    409,
  );
}

/** Match a schema name/alias against `listSchemas()` using the same precedence as `GET /api/schema/<name>`. */
function findSchemaByName(schemas: readonly LoadedSchema[], requested: string): LoadedSchema | null {
  const exact = schemas.find((s) => s.name === requested);
  if (exact) return exact;
  const byHash = uniqueMatch(
    schemas.filter((s) => s.identityHash === requested),
    requested,
  );
  if (byHash) return byHash;
  const slash = requested.indexOf('/');
  if (slash > 0 && slash < requested.length - 1) {
    const owner = requested.slice(0, slash);
    const local = requested.slice(slash + 1);
    const byOwner = uniqueMatch(
      schemas.filter((s) => s.ownerAppId === owner && (s.name === local || s.descriptiveName === local)),
      requested,
    );
    if (byOwner) return byOwner;
  }
  const byDesc = uniqueMatch(
    schemas.filter((s) => s.descriptiveName === requested),
    requested,
  );
  if (byDesc) return byDesc;
  const trimmed = requested.trim();
  if (trimmed !== requested) {
    const exactTrimmed = schemas.find((s) => s.name === trimmed);
    if (exactTrimmed) return exactTrimmed;
  }
  const folded = trimmed.toLowerCase();
  return uniqueMatch(
    schemas.filter((s) => s.descriptiveName !== null && s.descriptiveName.toLowerCase() === folded),
    trimmed,
  );
}

/** `GET /api/version` — client↔node compatibility handshake. */
export async function executeVersion(ctx: ClientContext): Promise<NodeVersion> {
  const body = await sendJsonObject(
    ctx.transport,
    'GET',
    LASTDB_API_ROUTES.version,
    'version',
    ctx.appId,
  );
  return parseNodeVersion(body);
}

/** Verify that the connected node reports `api_version >= required`. */
export async function executeRequireApiVersion(
  ctx: ClientContext,
  required: number,
  appLabel?: string,
): Promise<NodeVersion> {
  const node = await executeVersion(ctx);
  if (node.apiVersion < required) {
    throw new NodeTooOldError({
      reason: 'api_version_below_required',
      required,
      reported: node.apiVersion,
      build: node.build,
      app: appLabel ?? ctx.appId,
    });
  }
  return node;
}

/** `GET /api/system/auto-identity` — resolve the local owner identity. */
export async function executeAutoIdentity(ctx: ClientContext): Promise<AutoIdentityResult> {
  const res = await ctx.transport.send('GET', LASTDB_API_ROUTES.autoIdentity);
  if (res.status === 200) {
    return parseAutoIdentityResponse(res.body);
  }
  if (res.status === 503) {
    const body = isObject(res.body) ? res.body : {};
    return {
      provisioned: false,
      reason: typeof body['error'] === 'string' ? body['error'] : 'node_not_provisioned',
      next: typeof body['next'] === 'string' ? body['next'] : null,
    };
  }
  throw mapDataError('auto-identity', res.status, res.body, ctx.appId);
}

/** List schemas via `POST /v1/x/databases` (`action: 'schemas'`) on app sockets, or `GET /api/schemas` on owner sockets. */
export async function executeListSchemas(ctx: ClientContext): Promise<LoadedSchema[]> {
  if (ctx.isAppSocket) {
    const database = selectedDatabase(ctx.databasePath);
    const request: DatabasesSchemasRequest =
      database !== undefined ? { action: 'schemas', database } : { action: 'schemas' };
    const body = await executeAppDatabases(ctx, request);
    return parseSchemaListResponse(body);
  }
  const path = scopedApiPath(ctx.databasePath, LASTDB_API_ROUTES.schemas);
  const body = await sendJsonObject(ctx.transport, 'GET', path, 'schemas list', ctx.appId);
  return parseSchemaListResponse(body);
}

/** Look up a loaded schema (`POST /v1/x/databases` `schemas` on app sockets, `GET /api/schema/<encoded>` on owner sockets). Returns `null` when absent. */
export async function executeGetSchema(
  ctx: ClientContext,
  schemaName: string,
): Promise<LoadedSchema | null> {
  if (ctx.isAppSocket) {
    if (schemaName.trim().length === 0) {
      throw new RequestRejectedError('invalid_request', 'schema name must not be empty');
    }
    return findSchemaByName(await executeListSchemas(ctx), schemaName);
  }
  const path = schemaRoute(ctx.databasePath, schemaName);
  const res = await ctx.transport.send('GET', path);
  if (res.status === 200) {
    return parseGetSchemaResponse(res.body);
  }
  if (res.status === 404) {
    return null;
  }
  throw mapDataError('get schema', res.status, res.body, ctx.appId);
}

/** Resolve an app-owned schema descriptor against `listSchemas()`. */
export async function executeResolveSchema(
  ctx: ClientContext,
  descriptor: SchemaDescriptor,
): Promise<LoadedSchema | null> {
  return resolveLoadedSchema(await executeListSchemas(ctx), descriptor);
}
