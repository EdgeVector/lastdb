/**
 * Wire types for the owner-socket operations that are not record calls.
 */

export type JsonValue =
  | null
  | boolean
  | number
  | string
  | JsonValue[]
  | { [key: string]: JsonValue };

/**
 * Connection options. Pass `socketPath` to use that Unix socket verbatim, or
 * omit it to discover `LASTDB_SOCKET_PATH` → `FOLDDB_SOCKET_PATH` →
 * `<LASTDB_HOME or ~/.lastdb>/owner.sock` (or `folddb.sock` when only that one exists).
 */
export interface ConnectOptions<DatabaseId extends string | undefined = undefined> {
  /** Canonical app id this client acts as. */
  appId: string;
  /** Path to the node's Unix-domain control socket. */
  socketPath?: string;
  /** Database ID or local alias registered on this node. Omit for the default database. */
  databaseId?: DatabaseId;
  /** Headers attached to every request this client sends (per-call headers win). */
  defaultHeaders?: Record<string, string>;
  /** Best-effort client label (`X-LastDB-Client`). Defaults to `appId`. */
  clientId?: string;
  /** Per-request transport timeout in milliseconds (default 30_000). */
  timeoutMs?: number;
  /** Minimum node request-grammar version required (defaults to `LASTDB_SDK_API_VERSION`). */
  requireApiVersion?: number;
  /** Caller label for `NodeTooOldError` messages (defaults to `appId`). */
  appLabel?: string;
}

/** The node's answer to `GET /api/version`. */
export interface NodeVersion {
  /** The node's request-grammar version. */
  apiVersion: number;
  /** The node's build string, or `null` if it reports none. */
  build: string | null;
  /** Named features the node reports as on or off. */
  capabilities: Record<string, boolean>;
  /** The names of the app API extensions (`/v1/x/<name>`) the node serves. */
  extensions?: string[];
  /** The node's instance id, or `null` if it reports none. */
  instanceId: string | null;
  /** The oldest request-grammar version the node still serves. */
  minSupportedApiVersion?: number | null;
  /** The app API version the node serves. */
  appApiVersion?: number | null;
  /** The oldest app API version the node still serves. */
  minSupportedAppApiVersion?: number | null;
  /** The outbox format version the node writes now. */
  currentOutboxFormatVersion?: number | null;
  /** The oldest outbox format version the node still reads. */
  minSupportedOutboxFormatVersion?: number | null;
}

/** What became of a write that waits for a node that may decide it. */
export interface WriteStatus {
  /** The id of the write, as sent with it. */
  mutationId: string;
  /** `pending` while undecided, `published` or `not_accepted` once decided (both final), `unknown` if this node signed no waiting write under that id. */
  status: 'pending' | 'published' | 'not_accepted' | 'unknown';
}
