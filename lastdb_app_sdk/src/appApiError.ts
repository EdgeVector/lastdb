/**
 * Typed error for a refused app API reply.
 * Callers that read only `code` and `message` stay valid.
 */

import type { ErrorReason } from './appApi.generated.js';
import { LastDbError } from './errors.js';
import { isObject } from './responseParsers.js';

/** The node refused an app API call. Carries the HTTP status and the error object's `code`, `message`, `index`, `reason`. */
export class AppApiError extends LastDbError {
  /** The HTTP status of the reply. */
  readonly status: number;
  /** The error `code`, such as `busy` or `permission_denied`. Empty when the node sent none. */
  readonly code: string;
  /** Zero-based position when the refusal concerns one item in the list. */
  readonly index?: number;
  /** `exists`, `absent`, `revision`, or a newer daemon's additive reason when a write condition failed. */
  readonly reason?: ErrorReason | string;
  /** Seconds from the `Retry-After` response header when the node sent one. */
  readonly retryAfter?: number;

  /** Builds the error from the parts of a refused reply. */
  constructor(
    status: number,
    code: string,
    message: string,
    index?: number,
    reason?: ErrorReason | string,
    retryAfter?: number,
  ) {
    super(message);
    this.status = status;
    this.code = code;
    this.index = index;
    this.reason = reason;
    this.retryAfter = retryAfter;
  }
}

/** Build {@link AppApiError} from a non-200 app API body. */
export function appApiFailure(status: number, body: unknown, retryAfter?: number): AppApiError {
  const error = isObject(body) ? body['error'] : undefined;
  const text = (name: string): string | undefined =>
    isObject(error) && typeof error[name] === 'string' ? error[name] : undefined;
  const rawIndex = isObject(error) ? error['index'] : undefined;
  const index =
    typeof rawIndex === 'number' && Number.isInteger(rawIndex) && rawIndex >= 0
      ? rawIndex
      : undefined;
  const plain = typeof body === 'string' ? body.trim().slice(0, 300) : '';
  const message =
    text('message') ?? (plain.length > 0 ? plain : `app API request returned status ${status}`);
  const rawReason = text('reason');
  const reason = rawReason && rawReason.length > 0 ? rawReason : undefined;
  const rawCode = text('code');
  const code = rawCode && rawCode.length > 0 ? rawCode : status === 503 ? 'busy' : '';
  return new AppApiError(status, code, message, index, reason, retryAfter);
}

/** `Error.properties.code` of a read through an alternate key that is still being filled. */
export const KEY_FILLING_CODE = 'key_filling';

/**
 * True for a read refused because the alternate key it reads through is still
 * being filled, after the node's own wait. Read again: the same read answers
 * when the fill ends. Takes a thrown {@link AppApiError}, the `error` object of
 * a reply, or one failed item of a `read()` list (`{ error: { code } }`).
 */
export function isKeyFilling(failure: unknown): boolean {
  return hasCode(failure, [KEY_FILLING_CODE]);
}

/** `Error.properties.code` of a request that names a schema no schema on this node has. */
export const SCHEMA_ABSENT_CODE = 'schema_absent';

/**
 * True for a request refused because no schema of that exact name is on this node: the schema
 * is not installed or not loaded here (HTTP 404). Install or declare it; a retry does not help.
 * Takes the same shapes as {@link isKeyFilling}. Do not match the message text.
 */
export function isSchemaAbsent(failure: unknown): boolean {
  return hasCode(failure, [SCHEMA_ABSENT_CODE]);
}

/**
 * The codes of a refusal the node makes before it changes anything, for a node that is loaded
 * (`busy`), holding writes during an upgrade (`upgrading`), or still waiting for a
 * database's birth (`birth_pending`). The same call can succeed a little later.
 */
export const BUSY_CODES = ['busy', 'upgrading', 'birth_pending'] as const;

/**
 * True for a refusal with one of {@link BUSY_CODES} (HTTP 503 has `busy` when the node sent no
 * code). Takes the same shapes as {@link isKeyFilling}.
 */
export function isBusy(failure: unknown): boolean {
  return hasCode(failure, BUSY_CODES);
}

function hasCode(failure: unknown, codes: readonly string[]): boolean {
  if (!isObject(failure)) return false;
  const own = failure['code'];
  if (typeof own === 'string' && codes.includes(own)) return true;
  const inner = failure['error'];
  if (!isObject(inner)) return false;
  const code = inner['code'];
  return typeof code === 'string' && codes.includes(code);
}
