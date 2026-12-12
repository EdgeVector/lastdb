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
