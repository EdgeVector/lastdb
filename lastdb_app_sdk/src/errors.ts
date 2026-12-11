/**
 * Errors this SDK raises.
 *
 * A node refuses with one `ErrorEnvelope` at every status, on every route. That refusal is
 * an {@link AppApiError}. A reply that does not match the contract is an
 * {@link UnexpectedResponseError}; a request that does not match it never leaves the client.
 */

import type { Error as ContractError, ErrorCode, ErrorDetail, ErrorReason } from './contract.generated.js';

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
 * could not be reached or failed), or `protocol` (the reply was not JSON).
 */
export type TransportErrorKind = 'timeout' | 'protocol' | 'connect';

/** A socket failure: no socket, connection refused, timeout, or a reply that is not JSON. */
export class TransportError extends LastDbError {
  /** Why the request failed. */
  readonly kind: TransportErrorKind;
  /** The HTTP status, when the failure came with one. */
  readonly status?: number;

  constructor(message: string, kind: TransportErrorKind = 'connect', options: { status?: number } = {}) {
    super(message);
    this.kind = kind;
    this.status = options.status;
  }
}

/** A request or a reply that does not match the contract. */
export class UnexpectedResponseError extends LastDbError {
  constructor(
    message: string,
    /** The HTTP status the node sent, or 0 for a request refused before sending. */
    readonly status: number,
    /** The parsed body. */
    readonly body: unknown,
  ) {
    super(message);
  }
}

/** The node refused the call. Carries the HTTP status and the contract `Error`. */
export class AppApiError extends LastDbError {
  /** The HTTP status of the reply. */
  readonly status: number;
  /** The refusal code. */
  readonly code: ErrorCode;
  /** Zero-based position of the item the refusal concerns, when it concerns one. */
  readonly index?: number;
  /** Why a write condition failed, when one did. */
  readonly reason?: ErrorReason;
  /** The structured detail of the refusal, when the node built one. */
  readonly detail?: ErrorDetail;
  /** Seconds from the `Retry-After` header, when the node sent one. */
  readonly retryAfter?: number;

  constructor(status: number, error: ContractError, retryAfter?: number) {
    super(error.message);
    this.status = status;
    this.code = error.code;
    this.index = error.index;
    this.reason = error.reason;
    this.detail = error.detail;
    this.retryAfter = retryAfter;
  }
}

/** The node speaks another protocol version than this SDK. There is no supported range. */
export class VersionMismatchError extends LastDbError {
  constructor(
    /** What differs: `api_version` or `app_api_version`. */
    readonly field: 'api_version' | 'app_api_version',
    /** The version this SDK speaks. */
    readonly expected: number,
    /** The version the node reported. */
    readonly reported: number,
    /** The node's build string. */
    readonly build: string,
  ) {
    super(
      `this SDK speaks LastDB ${field} ${expected}; the node (build ${build}) reports ${reported}. ` +
        'Install the SDK release that matches the node.',
    );
  }
}

/** The code of a read through an alternate key that is still being filled. Read again. */
export const KEY_FILLING_CODE: ErrorCode = 'key_filling';

/** The code of a request that names a schema no schema on this node has. */
export const SCHEMA_ABSENT_CODE: ErrorCode = 'schema_absent';

/** Codes of a refusal made before anything changed; the same call can succeed a little later. */
export const BUSY_CODES: readonly ErrorCode[] = ['busy', 'upgrading', 'birth_pending'];

function codeOf(failure: unknown): unknown {
  if (failure instanceof AppApiError) return failure.code;
  if (typeof failure !== 'object' || failure === null) return undefined;
  const inner = (failure as { error?: unknown }).error;
  if (typeof inner !== 'object' || inner === null) return undefined;
  return (inner as { code?: unknown }).code;
}

/**
 * True for a read refused because its alternate key is still being filled. Takes a thrown
 * {@link AppApiError} or one failed item of a `read()` list (an `ErrorEnvelope`).
 */
export function isKeyFilling(failure: unknown): boolean {
  return codeOf(failure) === KEY_FILLING_CODE;
}

/** True for a request that names a schema this node does not have. Same inputs as {@link isKeyFilling}. */
export function isSchemaAbsent(failure: unknown): boolean {
  return codeOf(failure) === SCHEMA_ABSENT_CODE;
}

/** True for a refusal with one of {@link BUSY_CODES}. Same inputs as {@link isKeyFilling}. */
export function isBusy(failure: unknown): boolean {
  const code = codeOf(failure);
  return typeof code === 'string' && (BUSY_CODES as readonly string[]).includes(code);
}
