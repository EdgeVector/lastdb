/**
 * @lastdb/app-sdk — the runtime SDK for LastDB apps.
 *
 * Every wire type, the route table and the action reply maps are generated from the two
 * OpenAPI documents of `contracts/lastdb_api` (`contract.generated.ts`). The client checks
 * each request and each reply against the contract schemas at run time.
 */

export * from './contract.generated.js';

export { connect, LastDbClient, ownerClient } from './client.js';
export type {
  ConnectOptions,
  CreateDatabaseInput,
  LastDbClientOptions,
  OwnerClientOptions,
  SchemaDescriptor,
} from './client.js';

export type { ActionReply, CallOptions } from './call.js';
export { contractMismatch } from './validate.js';

export {
  AppApiError,
  BUSY_CODES,
  isBusy,
  isKeyFilling,
  isSchemaAbsent,
  KEY_FILLING_CODE,
  LastDbError,
  SCHEMA_ABSENT_CODE,
  TransportError,
  UnexpectedResponseError,
  VersionMismatchError,
} from './errors.js';
export type { TransportErrorKind } from './errors.js';

export { REQUEST_ID_HEADER, udsTransport } from './transport.js';
export type { RawResponse, Transport, TransportOptions, TransportSendOptions } from './transport.js';
