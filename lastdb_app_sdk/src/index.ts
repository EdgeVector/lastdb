/**
 * @lastdb/app-sdk — the runtime SDK for LastDB apps.
 *
 * Wraps a node's Unix-socket data plane. App API calls are `read`, `write`,
 * `changes`, and `databases` (`/v1`). The owner socket also serves version,
 * identity, the schema list, named databases, and the status of a write that waits.
 */

export { connect, LastDbClient, ownerClient } from './client.js';
export type { LastDbClientOptions, OwnerClientOptions } from './client.js';

export {
  AppApiError,
  BUSY_CODES,
  isBusy,
  isKeyFilling,
  isSchemaAbsent,
  KEY_FILLING_CODE,
  SCHEMA_ABSENT_CODE,
} from './appApi.js';
export type { AppRegistration, DatabasesReplyFor } from './appApi.js';
export type {
  AllSchemas,
  AppBindExtensionReply,
  AppBindExtensionRequest,
  ChangeEntry,
  ChangesReply,
  ChangesRequest,
  DatabaseName,
  DatabaseSelector,
  DatabasesAcceptLinkRequest,
  DatabasesBootstrapRelayReply,
  DatabasesBootstrapRelayRequest,
  DatabasesGrantMember,
  DatabasesGrantReply,
  DatabasesGrantRequest,
  DatabasesPublicationStatusRequest,
  DatabasesPublicationReply,
  DatabasesGrantsReply,
  DatabasesGrantsRequest,
  DatabasesHead,
  DatabasesHeadsReply,
  DatabasesHeadsRequest,
  DatabasesRelaysReply,
  DatabasesRelaysRequest,
  DatabasesRemoveMemberRequest,
  DatabasesCreateRequest,
  DatabasesDatabaseReply,
  DatabasesDeclareReply,
  DatabasesDeclareRequest,
  DatabasesListItem,
  DatabasesListReply,
  DatabasesListRequest,
  DatabasesMay,
  DatabasesPublish,
  DatabasesPublishAttempt,
  DatabasesRetention,
  DatabasesReply,
  DatabasesRequest,
  DatabasesSchema,
  DatabasesSchemasReply,
  DatabasesSchemasRequest,
  DatabasesShareLinkReply,
  DatabasesShareLinkRequest,
  DatabasesStatusReply,
  DatabasesWriteStatusRequest,
  DefinitionMap,
  Error,
  ErrorCode,
  ErrorEnvelope,
  ErrorReason,
  FieldValues,
  FileInfo,
  FileLink,
  InlineFileInfo,
  Key,
  KeyInput,
  ListingAccess,
  ListingSchemaSide,
  ManifestAccess,
  ManifestNameList,
  ManifestSchemaSide,
  OrderValue,
  Range,
  RangeAll,
  RangeBounds,
  RangeFieldFrom,
  RangeFieldPrefix,
  RangeFieldUntil,
  RangePrefix,
  RangeSorted,
  ReadByKey,
  ReadByRange,
  ReadItem,
  ReadKeyList,
  ReadKeysPage,
  ReadRecordsPage,
  ReadReply,
  ReadRequest,
  ReadResult,
  ReadWithoutKey,
  Record,
  SchemaName,
  WriteCreate,
  WriteDelete,
  WriteItem,
  WriteReplace,
  WriteRequest,
  WritePending,
  WriteResult,
} from './appApi.generated.js';
export {
  APP_API_CHANGES_KEPT,
  APP_API_CHANGES_PAGE_CAP,
  APP_API_CHANGES_PAGE_DEFAULT,
  APP_API_ERROR_CODES,
  APP_API_ERROR_REASONS,
  APP_API_MANIFEST_ACCESS_ENTRIES,
  APP_API_MAX_BODY_BYTES,
  APP_API_READ_PAGE_CAP,
  APP_API_READ_PAGE_DEFAULT,
  APP_API_MUTATIONS_PER_REQUEST,
  APP_API_READS_PER_REQUEST,
} from './appApi.generated.js';

export { LASTDB_API_ROUTES } from './databases.js';
export type {
  CreateDatabaseRequest,
  DatabasePermissions,
  ListedDatabase,
  PublishAttempt,
  PublishOutcome,
  ReceivedPublish,
} from './databases.js';

export {
  LASTDB_MIN_SUPPORTED_API_VERSION,
  LASTDB_SDK_API_VERSION,
} from './apiVersion.generated.js';

export {
  REQUEST_ID_HEADER,
  udsTransport,
} from './transport.js';
export type {
  BinaryResponse,
  RawResponse,
  Transport,
  TransportOptions,
  TransportSendOptions,
} from './transport.js';

export type {
  AutoIdentityResult,
  LoadedSchema,
  SchemaDescriptor,
} from './schemaOps.js';

export type {
  ConnectOptions,
  JsonValue,
  NodeVersion,
  WriteStatus,
} from './types.js';

export {
  AuthenticationRequiredError,
  CasConflictError,
  classifyPermissionReason,
  LastDbError,
  NodeTooOldError,
  nodeTooOldMessage,
  PermissionDeniedError,
  RequestRejectedError,
  TransportError,
  UnexpectedResponseError,
} from './errors.js';
export type {
  AuthenticationRequiredReason,
  CasConflictDetail,
  NodeTooOldDetail,
  NodeTooOldReason,
  PermissionCategory,
  TransportErrorKind,
} from './errors.js';
export type { MailboxHeader, MailboxReply, MailboxRequest } from './mailbox.js';
