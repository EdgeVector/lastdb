/**
 * @lastdb/app-sdk, the runtime SDK for LastDB apps.
 *
 * Generated from the two OpenAPI documents of `contracts/lastdb_api` by
 * `scripts/ci/ts_sdk_gen.py`: every wire type (`contract.generated.ts`) and the client
 * (`client.generated.ts`). `transport.ts` moves the bytes.
 */

export * from './contract.generated.js';
export * from './client.generated.js';
export { send } from './transport.js';
export type { Reply } from './transport.js';

import type { AppFeaturesReply } from './contract.generated.js';

/** Require an explicitly advertised request field before sending it to the node. */
export function requireRequestOption(features: AppFeaturesReply, operation: string, field: string): void {
  const options = features.request_options;
  const fields = options !== undefined && Object.prototype.hasOwnProperty.call(options, operation)
    ? options[operation]
    : undefined;
  if (!Array.isArray(fields) || !fields.includes(field)) {
    throw new Error(`The node does not advertise request option ${operation}.${field}`);
  }
}
