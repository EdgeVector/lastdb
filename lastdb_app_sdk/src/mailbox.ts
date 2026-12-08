import { executeAppMailbox } from './appApi.js';
import type { ClientContext } from './databases.js';
import type { JsonValue } from './types.js';

export interface MailboxHeader {
  version: 1;
  kind: 'mailbox';
  address: string;
  issued_at_ms: string;
}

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
  ok: true;
  [field: string]: JsonValue;
}

export function executeMailbox(ctx: ClientContext, request: MailboxRequest): Promise<MailboxReply> {
  return executeAppMailbox(ctx, request);
}
