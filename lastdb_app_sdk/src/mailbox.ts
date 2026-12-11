import { executeAppMailbox } from './appApi.js';
import type { ClientContext } from './databases.js';
import type { JsonValue } from './types.js';

/** The header of a sealed mailbox object. */
export interface MailboxHeader {
  /** The header version. Always 1. */
  version: 1;
  /** The object kind. Always `mailbox`. */
  kind: 'mailbox';
  /** The mailbox address the object is for. */
  address: string;
  /** When the object was issued, in milliseconds since the epoch, as a string. */
  issued_at_ms: string;
}

/**
 * One mailbox call, chosen by `action`: `identity`, `sign`, `verify`, `seal`, `open`,
 * `register_voucher`, `upload` or `fetch`. Sent to `POST /v1/x/mailbox`.
 */
export type MailboxRequest =
  | { action: 'identity' }
  | { action: 'sign'; purpose: string; payload: JsonValue }
  | { action: 'verify'; purpose: string; statement: string }
  | { action: 'seal'; header: MailboxHeader; recipient_key: string; plaintext: string }
  | { action: 'open'; object: string }
  | { action: 'register_voucher'; voucher_hash: string; address: string; ends_at_ms: number; environment?: 'dev' | 'prod' }
  | { action: 'upload'; object: string; voucher?: string; environment?: 'dev' | 'prod' }
  | { action: 'fetch'; kind: 'mailbox' | 'deliver'; address: string; environment?: 'dev' | 'prod' };

/** Action-specific result fields. Binary object/statement/plaintext fields are standard base64. */
export interface MailboxReply {
  /** Always `true` on success. */
  ok: true;
  [field: string]: JsonValue;
}

export function executeMailbox(ctx: ClientContext, request: MailboxRequest): Promise<MailboxReply> {
  return executeAppMailbox(ctx, request);
}
