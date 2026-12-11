/**
 * Typed error taxonomy for the LastDB app SDK.
 *
 * Every class maps to a discriminated response the node returns — there is no
 * catch-all "request failed".
 */

import type { JsonValue } from './types.js';

/** Base class for every error this SDK raises. */
export class LastDbError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/**
 * Why a request produced no reply: `timeout` (no answer in time), `connect` (the socket
 * could not be reached or failed), or `protocol` (the request or the reply was invalid).
 */
export type TransportErrorKind = 'timeout' | 'protocol' | 'connect';

/** A network/transport failure (socket error, connection refused, timeout, etc.). */
export class TransportError extends LastDbError {
  /** Why the request failed. */
  readonly kind: TransportErrorKind;
  /** The HTTP status, when the failure came with one. */
  readonly status?: number;

  constructor(
    message: string,
    kind: TransportErrorKind = 'connect',
    options: { status?: number } = {},
  ) {
    super(message);
    this.kind = kind;
    this.status = options.status;
  }
}

/** The node answered with an HTTP status the SDK has no specific class for. */
export class UnexpectedResponseError extends LastDbError {
  constructor(
    message: string,
    /** The HTTP status the node sent. */
    readonly status: number,
    /** The parsed response body. */
    readonly body: unknown,
  ) {
    super(message);
  }
}

/** Posture or namespace denial category (`403`). */
export type PermissionCategory =
  | 'namespace_denied'
  | 'unverified_identity'
  | 'write_denied'
  | 'unknown';

/** The node refused the call because the app or key lacks permission (`403`). */
export class PermissionDeniedError extends LastDbError {
  /** The kind of denial, worked out from the reason text. */
  readonly category: PermissionCategory;

  constructor(
    /** The node's reason text. */
    readonly reason: string,
    category?: PermissionCategory,
  ) {
    super(reason);
    this.category = category ?? classifyPermissionReason(reason);
  }
}

/** Classify the node's `403` permission-denied reason into a {@link PermissionCategory}. */
export function classifyPermissionReason(reason: string): PermissionCategory {
  const r = reason.toLowerCase();
  if (r.includes('is not granted') && r.includes('isolated namespace')) {
    return 'namespace_denied';
  }
  if (r.includes('code-signature-verified app identity')) {
    return 'unverified_identity';
  }
  if (
    r.includes('write denied by namespace isolation') ||
    r.includes('this member cannot submit this shared mutation') ||
    r.includes('this node holds no permission to write in this database') ||
    r.includes('unavailable on a received database')
  ) {
    return 'write_denied';
  }
  return 'unknown';
}

/** Why a call needed credentials: the session ran out (`session_expired`) or another failure (`auth_failed`). */
export type AuthenticationRequiredReason = 'session_expired' | 'auth_failed';

/** Credential failure (`401`). */
export class AuthenticationRequiredError extends LastDbError {
  constructor(
    /** Why authentication failed. */
    readonly reason: AuthenticationRequiredReason,
    message: string,
    /** The parsed response body, or `null`. */
    readonly body: unknown = null,
  ) {
    super(message);
  }
}

/** Request shape, target lookup, conflict, or payload-size rejection (`400`/`404`/`409`/`413`). */
export class RequestRejectedError extends LastDbError {
  constructor(
    /** The node's error kind or code, such as `invalid_request` or `not_found`. */
    readonly kind: string,
    message: string,
    /** The parsed response body, or `null`. */
    readonly body: unknown = null,
    /** The HTTP status: 400, 404, 409 or 413. */
    readonly status: number = 400,
  ) {
    super(message);
  }
}

/** Why the SDK decided the node is too old (`api_version_below_required` or `unknown_key`). */
export type NodeTooOldReason = 'api_version_below_required' | 'unknown_key';

/** The facts {@link NodeTooOldError} carries for a one-line remedy. */
export interface NodeTooOldDetail {
  /** Which check failed. */
  reason: NodeTooOldReason;
  /** The `api_version` the client needs. */
  required?: number;
  /** The `api_version` the node reported, or `null` if it reported none. */
  reported: number | null;
  /** The node's build string, when it reported one. */
  build: string | null;
  /** The label of the app or client that needed the newer node. */
  app?: string;
}

/** The one line an operator needs. Same shape from every app. */
export function nodeTooOldMessage(detail: NodeTooOldDetail): string {
  const who = detail.app ?? 'this client';
  const build = detail.build ? ` (build ${detail.build})` : '';
  const remedy = 'Run: brew upgrade lastdb && lastdb service restart';
  if (detail.reason === 'unknown_key') {
    const need =
      detail.required !== undefined ? ` ${who} needs api_version >= ${detail.required}.` : '';
    return (
      `LastDB node does not know a request key ${who} sent` +
      ` (400 unknown_key)${build}: the client is newer than the node.${need} ${remedy}`
    );
  }
  const reported = detail.reported === null ? 'no api_version' : `api_version ${detail.reported}`;
  return (
    `${who} needs LastDB api_version >= ${detail.required ?? '?'}; ` +
    `this node reports ${reported}${build}. ${remedy}`
  );
}

/** The node is older than this client needs. Subclasses {@link RequestRejectedError}. */
export class NodeTooOldError extends RequestRejectedError {
  constructor(
    /** The facts behind the message. */
    readonly detail: NodeTooOldDetail,
    body: unknown = null,
  ) {
    super(detail.reason, nodeTooOldMessage(detail), body, 400);
  }
}

/** The detail fields the node carries on a `409 {error:"cas_conflict"}` body. */
export interface CasConflictDetail {
  /** The schema of the record. */
  schema?: string;
  /** The key of the record. */
  key?: string;
  /** The state the caller expected. */
  expected?: string;
  /** The state the record had, or `null` if it has none. */
  actual?: string | null;
  /** The node's message. */
  message?: string;
}

/** A compare-and-set (CAS) precondition did not hold (`409 {error:"cas_conflict"}`). */
export class CasConflictError extends LastDbError {
  /** The schema of the record, or `null` if the node did not say. */
  readonly schema: string | null;
  /** The key of the record, or `null` if the node did not say. */
  readonly key: string | null;
  /** The state the caller expected, or `null`. */
  readonly expected: string | null;
  /** The state the record had, or `null`. */
  readonly actual: string | null;

  constructor(
    detail: CasConflictDetail = {},
    /** The parsed response body, or `null`. */
    readonly body: unknown = null,
  ) {
    super(detail.message ?? casConflictMessage(detail));
    this.schema = detail.schema ?? null;
    this.key = detail.key ?? null;
    this.expected = detail.expected ?? null;
    this.actual = detail.actual ?? null;
  }
}

function casConflictMessage(detail: CasConflictDetail): string {
  const where = detail.schema !== undefined ? ` on schema '${detail.schema}'` : '';
  const values =
    detail.expected !== undefined || detail.actual !== undefined
      ? ` (expected ${JSON.stringify(detail.expected ?? null)}, actual ${JSON.stringify(detail.actual ?? null)})`
      : '';
  return `CAS conflict${where}: the row changed since the expected precondition${values}`;
}

/** Whether a value is a non-array JSON object. */
export function isObject(value: unknown): value is Record<string, JsonValue> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function authenticationRequiredReason(body: {
  code?: string;
  error?: string;
  message?: string;
}): AuthenticationRequiredReason {
  const text = `${body.code ?? ''} ${body.error ?? ''} ${body.message ?? ''}`.toLowerCase();
  if ((text.includes('session') || text.includes('token')) && text.includes('expired')) {
    return 'session_expired';
  }
  return 'auth_failed';
}

function casConflictDetailOf(body: unknown): CasConflictDetail {
  const detail: CasConflictDetail = {};
  if (!isObject(body)) return detail;
  if (typeof body['schema'] === 'string') detail.schema = body['schema'];
  if (typeof body['key'] === 'string') detail.key = body['key'];
  if (typeof body['expected'] === 'string') detail.expected = body['expected'];
  if (typeof body['actual'] === 'string' || body['actual'] === null) {
    detail.actual = body['actual'];
  }
  if (typeof body['message'] === 'string') detail.message = body['message'];
  return detail;
}

function extractErrorMessage(body: unknown, fallback: string): string {
  if (typeof body === 'string' && body.trim().length > 0) return body.trim();
  if (isObject(body)) {
    for (const field of ['message', 'reason', 'error']) {
      const candidate = body[field];
      if (typeof candidate === 'string' && candidate.length > 0) return candidate;
    }
  }
  return fallback;
}

/** Map a non-200 data-plane response into the SDK's typed error hierarchy. */
export function mapDataError(
  verb: string,
  status: number,
  body: unknown,
  appId: string,
): Error {
  const b = (isObject(body) ? body : {}) as {
    kind?: string;
    code?: string;
    error?: string;
    reason?: string;
    message?: string;
  };
  if (status === 401) {
    return new AuthenticationRequiredError(
      authenticationRequiredReason(b),
      extractErrorMessage(body, `${verb} requires authentication`),
      body ?? null,
    );
  }
  if (status === 409 && b.error === 'cas_conflict') {
    return new CasConflictError(casConflictDetailOf(body), body ?? null);
  }
  if (status === 403) {
    return new PermissionDeniedError(extractErrorMessage(body, `${verb} permission denied`));
  }
  if (status === 400) {
    if (b.kind === 'unknown_key') {
      return new NodeTooOldError(
        { reason: 'unknown_key', reported: null, build: null, app: appId },
        body ?? null,
      );
    }
    const hasDetail = typeof b.message === 'string' || typeof b.reason === 'string';
    const kind =
      typeof b.kind === 'string'
        ? b.kind
        : hasDetail && typeof b.error === 'string'
          ? b.error
          : 'invalid_request';
    return new RequestRejectedError(
      kind,
      extractErrorMessage(body, `${verb} rejected`),
      body ?? null,
      400,
    );
  }
  if (status === 404) {
    return new RequestRejectedError(
      'not_found',
      extractErrorMessage(body, `${verb} target not found`),
      body ?? null,
      404,
    );
  }
  if (status === 409) {
    return new RequestRejectedError(
      typeof b.error === 'string' ? b.error : 'conflict',
      extractErrorMessage(body, `${verb} conflict`),
      body ?? null,
      409,
    );
  }
  if (status === 413) {
    return new RequestRejectedError(
      typeof b.error === 'string' ? b.error : 'payload_too_large',
      extractErrorMessage(body, `${verb} payload too large`),
      body ?? null,
      413,
    );
  }
  return new UnexpectedResponseError(
    extractErrorMessage(body, `${verb} returned ${status}`),
    status,
    body,
  );
}
