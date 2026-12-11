/**
 * HTTP/1.1 JSON and binary transport over the node's Unix-domain socket.
 *
 * `lastdbd` serves its route table (`lastdb_uds::uds_router::route`) on
 * `owner.sock`. Node's built-in `http` client reaches that socket through
 * the `socketPath` request option.
 */

import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { request as httpRequest, type IncomingMessage } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';

import { TransportError } from './errors.js';

const SOCKET_FILE_NAME = 'owner.sock';
/** The owner socket's name before the rename; used only when `owner.sock` is absent. */
const LEGACY_SOCKET_FILE_NAME = 'folddb.sock';
const LASTDB_SOCKET_PATH_ENV = 'LASTDB_SOCKET_PATH';
const FOLDDB_SOCKET_PATH_ENV = 'FOLDDB_SOCKET_PATH';

/**
 * Per-request correlation-ID header read by the node's request-ops telemetry.
 * Minted fresh per request unless supplied per-call or via `defaultHeaders`.
 */
export const REQUEST_ID_HEADER = 'x-lastdb-request-id';

/** A parsed HTTP response: status + the parsed JSON body (or `null`). */
export interface RawResponse {
  /** The HTTP status. */
  status: number;
  /** The parsed JSON body, or `null` when the body is empty. */
  body: unknown;
  /** Seconds from the `Retry-After` response header when sent as a non-negative integer. */
  retryAfter?: number;
}

/** A binary HTTP response from routes that stream `application/octet-stream`. */
export interface BinaryResponse {
  /** The HTTP status. */
  status: number;
  /** Lowercase response headers. */
  headers: Record<string, string>;
  /** Raw response bytes on 2xx replies; empty on non-2xx replies. */
  bytes: Uint8Array;
  /** Parsed JSON or plain-text error body on non-2xx replies; `null` on 2xx. */
  errorBody: unknown;
}

/** Options for one transport request. */
export interface TransportSendOptions {
  /** Headers for this request. They win over the transport's default headers. */
  headers?: Record<string, string>;
  /** The request body, sent as JSON. */
  body?: unknown;
  /** Override this transport's timeout for one request. */
  timeoutMs?: number;
}

/** The transport contract the client depends on. */
export interface Transport {
  /** A short description of where this transport points (for diagnostics). */
  readonly target: string;
  /** Perform one request and return the parsed JSON response. */
  send(method: 'GET' | 'POST', path: string, options?: TransportSendOptions): Promise<RawResponse>;
  /** Perform one request expecting a binary `application/octet-stream` 2xx body. */
  sendBinary?(
    method: 'GET' | 'POST',
    path: string,
    options?: TransportSendOptions,
  ): Promise<BinaryResponse>;
}

/** Per-request options for the Unix-domain socket transport. */
export interface TransportOptions {
  /** Per-request timeout in milliseconds (defaults to 30_000). */
  timeoutMs?: number;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

/** Build a {@link Transport} that speaks HTTP over a Unix-domain socket. */
export function udsTransport(
  socketPath: string,
  defaultHeaders: Record<string, string> = {},
  options: TransportOptions = {},
): Transport {
  return new NodeHttpTransport(socketPath, `unix:${socketPath}`, defaultHeaders, options);
}

function expandTilde(p: string): string {
  if (p === '~') return homedir();
  if (p.startsWith('~/')) return join(homedir(), p.slice(2));
  return p;
}

function resolveSocketPath(env: NodeJS.ProcessEnv): string | null {
  const lastdbExplicit = env[LASTDB_SOCKET_PATH_ENV];
  if (lastdbExplicit && lastdbExplicit.length > 0) {
    return expandTilde(lastdbExplicit);
  }
  const explicit = env[FOLDDB_SOCKET_PATH_ENV];
  if (explicit && explicit.length > 0) {
    return expandTilde(explicit);
  }
  const lastdbHome = env.LASTDB_HOME;
  const home =
    lastdbHome && lastdbHome.length > 0
      ? expandTilde(lastdbHome)
      : homedir()
        ? join(homedir(), '.lastdb')
        : null;
  if (home === null) return null;
  const path = join(home, SOCKET_FILE_NAME);
  const legacy = join(home, LEGACY_SOCKET_FILE_NAME);
  return !existsSync(path) && existsSync(legacy) ? legacy : path;
}

/**
 * Open the discovered data-plane socket (`LASTDB_SOCKET_PATH`, then
 * `FOLDDB_SOCKET_PATH`, then `<LASTDB_HOME or ~/.lastdb>/owner.sock`, or
 * `folddb.sock` when only that one exists).
 */
export function openDiscoveredSocket(options: {
  defaultHeaders?: Record<string, string>;
  timeoutMs?: number;
  env?: NodeJS.ProcessEnv;
}): Transport {
  const { defaultHeaders = {}, timeoutMs } = options;
  const resolved = resolveSocketPath(options.env ?? process.env);
  if (resolved === null || !existsSync(resolved)) {
    throw new TransportError(
      `no LastDB socket at ${resolved ?? '(unresolved path)'}; set LASTDB_SOCKET_PATH or pass socketPath`,
      'connect',
    );
  }
  return udsTransport(resolved, defaultHeaders, { timeoutMs });
}

/** Case-insensitively merge request header layers (later layers override earlier ones). */
function mergeHeaders(
  ...layers: Array<Record<string, string> | undefined>
): Record<string, string> {
  const merged: Record<string, string> = {};
  const keyByLower = new Map<string, string>();
  for (const layer of layers) {
    if (!layer) continue;
    for (const [key, value] of Object.entries(layer)) {
      const lower = key.toLowerCase();
      const prior = keyByLower.get(lower);
      if (prior !== undefined && prior !== key) {
        delete merged[prior];
      }
      keyByLower.set(lower, key);
      merged[key] = value;
    }
  }
  return merged;
}

function hasHeader(headers: Record<string, string>, lowerName: string): boolean {
  return Object.keys(headers).some((k) => k.toLowerCase() === lowerName);
}

function parseRetryAfter(header: string | string[] | undefined): number | undefined {
  const raw = Array.isArray(header) ? header[0] : header;
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  const seconds = Number(trimmed);
  return Number.isSafeInteger(seconds) ? seconds : undefined;
}

/** Return a transport sharing the same target and timeout with `lowerName` removed from `defaultHeaders`. */
export function withoutDefaultHeader(transport: Transport, lowerName: string): Transport {
  return transport instanceof NodeHttpTransport ? transport.withoutHeader(lowerName) : transport;
}

class NodeHttpTransport implements Transport {
  private readonly timeoutMs: number;

  constructor(
    private readonly socketPath: string,
    readonly target: string,
    private readonly defaultHeaders: Record<string, string> = {},
    options: TransportOptions = {},
  ) {
    this.timeoutMs = options.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    if (!Number.isFinite(this.timeoutMs) || this.timeoutMs <= 0) {
      throw new TransportError(
        `transport timeoutMs must be a positive finite number, got ${String(options.timeoutMs)}`,
        'protocol',
      );
    }
  }

  withoutHeader(lowerName: string): NodeHttpTransport {
    if (!hasHeader(this.defaultHeaders, lowerName)) return this;
    const filtered: Record<string, string> = {};
    for (const [key, value] of Object.entries(this.defaultHeaders)) {
      if (key.toLowerCase() !== lowerName) filtered[key] = value;
    }
    return new NodeHttpTransport(this.socketPath, this.target, filtered, {
      timeoutMs: this.timeoutMs,
    });
  }

  async send(
    method: 'GET' | 'POST',
    path: string,
    options: TransportSendOptions = {},
  ): Promise<RawResponse> {
    const { status, retryAfter, buf } = await this.execute(
      method,
      path,
      'application/json',
      options,
    );
    const meta = retryAfter !== undefined ? { retryAfter } : {};
    if (buf.byteLength === 0) return { status, ...meta, body: null };
    const text = buf.toString('utf8');
    try {
      return { status, ...meta, body: JSON.parse(text) };
    } catch {
      if (status >= 200 && status < 300) {
        throw new TransportError(
          `non-JSON response (${status}) from ${this.target}${path}: ${text.slice(0, 200)}`,
          'protocol',
          { status },
        );
      }
      return { status, ...meta, body: text };
    }
  }

  private execute(
    method: 'GET' | 'POST',
    path: string,
    defaultAccept: string,
    options: TransportSendOptions,
  ): Promise<{ status: number; retryAfter?: number; buf: Buffer }> {
    const timeoutMs = options.timeoutMs ?? this.timeoutMs;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      return Promise.reject(
        new TransportError(
          `request timeoutMs must be a positive finite number, got ${String(timeoutMs)}`,
          'protocol',
        ),
      );
    }
    const headers = mergeHeaders({ accept: defaultAccept }, this.defaultHeaders, options.headers);
    if (!hasHeader(headers, REQUEST_ID_HEADER)) {
      headers[REQUEST_ID_HEADER] = randomUUID();
    }
    const payload = encodeRequestBody(options.body, headers);

    return new Promise((resolve, reject) => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (value: { status: number; retryAfter?: number; buf: Buffer }): void => {
        if (settled) return;
        settled = true;
        if (timer !== undefined) clearTimeout(timer);
        resolve(value);
      };
      const fail = (err: Error): void => {
        if (settled) return;
        settled = true;
        if (timer !== undefined) clearTimeout(timer);
        reject(
          err instanceof TransportError
            ? err
            : new TransportError(`request to ${this.target}${path} failed: ${err.message}`, 'connect'),
        );
      };
      const req = httpRequest(
        { socketPath: this.socketPath, method, path, headers, timeout: timeoutMs },
        (res: IncomingMessage) => {
          const chunks: Buffer[] = [];
          const retryAfter = parseRetryAfter(res.headers['retry-after']);
          res.on('data', (chunk: Buffer) => chunks.push(chunk));
          res.on('error', fail);
          res.on('close', () => {
            if (!settled && !res.complete) {
              fail(
                new TransportError(
                  `response from ${this.target}${path} closed before completion`,
                  'connect',
                ),
              );
            }
          });
          res.on('end', () => {
            finish({
              status: res.statusCode ?? 0,
              ...(retryAfter !== undefined ? { retryAfter } : {}),
              buf: Buffer.concat(chunks),
            });
          });
        },
      );
      // Settle here. `req.destroy(err)` is documented to emit `error`, and Node
      // does, but Bun 1.3.10 does not emit `error` for a unix-socket request
      // that never received a response. The promise used to stay pending and
      // the process stayed alive for as long as the socket handle did. A hard
      // timer covers a runtime whose `timeout` event does not arm.
      const expire = (): void => {
        fail(
          new TransportError(
            `request to ${this.target}${path} timed out after ${timeoutMs}ms`,
            'timeout',
          ),
        );
        req.destroy();
        req.socket?.unref();
      };
      timer = setTimeout(expire, timeoutMs);
      if (settled) clearTimeout(timer);
      req.on('timeout', expire);
      req.on('error', fail);
      if (payload !== undefined) req.write(payload);
      req.end();
    });
  }
}

function encodeRequestBody(body: unknown, headers: Record<string, string>): Buffer | undefined {
  if (body === undefined) return undefined;
  if (body instanceof Uint8Array || body instanceof ArrayBuffer) {
    const buf =
      body instanceof Uint8Array
        ? Buffer.isBuffer(body)
          ? body
          : Buffer.from(body.buffer, body.byteOffset, body.byteLength)
        : Buffer.from(body);
    if (!hasHeader(headers, 'content-type')) headers['content-type'] = 'application/octet-stream';
    headers['content-length'] = String(buf.byteLength);
    return buf;
  }
  const buf = Buffer.from(JSON.stringify(body), 'utf8');
  if (!hasHeader(headers, 'content-type')) headers['content-type'] = 'application/json';
  headers['content-length'] = String(buf.byteLength);
  return buf;
}
