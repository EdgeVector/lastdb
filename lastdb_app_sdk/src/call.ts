/**
 * One call of any contract route, by operation id.
 *
 * The method, path, request type and reply types come from the generated route table. The
 * request is checked against its contract schema before it is sent; the reply is checked
 * against the schema of its status. Every refusal is an `ErrorEnvelope` and throws
 * {@link AppApiError}.
 */

import {
  ACTION_REPLY_SCHEMAS,
  ROUTES,
  type ActionReplies,
  type ErrorEnvelope,
  type OperationId,
  type RouteTypes,
} from './contract.generated.js';
import { AppApiError, UnexpectedResponseError } from './errors.js';
import type { Transport } from './transport.js';
import { contractMismatch } from './validate.js';

/** Per-call options. */
export interface CallOptions {
  /** Headers for this call. They win over the client's default headers. */
  headers?: Record<string, string>;
  /** Override the transport timeout for this call, in milliseconds. */
  timeoutMs?: number;
}

/** The reply type of one action of an action route (`databases`, `mailbox`). */
export type ActionReply<
  Op extends keyof ActionReplies,
  A extends string,
> = A extends keyof ActionReplies[Op] ? ActionReplies[Op][A] : never;

interface RouteFacts {
  readonly method: 'GET' | 'POST';
  readonly path: string;
  readonly body: 'json' | 'optional_json' | 'query' | 'none';
  readonly request: string | null;
  readonly query: readonly string[];
  readonly responses: { readonly [status: string]: string };
}

function routeOf(op: OperationId): RouteFacts {
  return ROUTES[op] as unknown as RouteFacts;
}

function fillPath(template: string, params: { [name: string]: string }): string {
  return template.replace(/\{([A-Za-z_]+)\}/g, (_, name: string) => {
    const value = params[name];
    if (value === undefined || value.length === 0) {
      throw new UnexpectedResponseError(`path parameter ${name} is required`, 0, params);
    }
    return encodeURIComponent(value);
  });
}

function queryString(request: unknown, names: readonly string[]): string {
  if (request === undefined) return '';
  const search = new URLSearchParams();
  const fields = request as { [name: string]: unknown };
  for (const name of names) {
    const value = fields[name];
    if (value !== undefined) search.set(name, String(value));
  }
  const text = search.toString();
  return text.length > 0 ? `?${text}` : '';
}

/** Send one call of route `op` and return its checked reply. */
export async function callRoute<Op extends OperationId>(
  transport: Transport,
  op: Op,
  request: RouteTypes[Op]['request'],
  params: RouteTypes[Op]['params'],
  options: CallOptions = {},
  replySchema?: string,
): Promise<RouteTypes[Op]['reply']> {
  const route = routeOf(op);
  if (route.body === 'query' && request !== undefined) {
    const problem = contractMismatchQuery(route, request);
    if (problem !== null) throw new UnexpectedResponseError(`request: ${problem}`, 0, request);
  } else if (route.request !== null && request !== undefined) {
    const problem = contractMismatch(route.request, request);
    if (problem !== null) throw new UnexpectedResponseError(`request: ${problem}`, 0, request);
  } else if (route.body === 'json') {
    throw new UnexpectedResponseError(`${op} requires a request body`, 0, request);
  }
  const path = fillPath(route.path, params as { [name: string]: string }) +
    (route.body === 'query' ? queryString(request, route.query) : '');
  const send: { body?: unknown; headers?: Record<string, string>; timeoutMs?: number } = {};
  if ((route.body === 'json' || route.body === 'optional_json') && request !== undefined) send.body = request;
  if (options.headers !== undefined) send.headers = options.headers;
  if (options.timeoutMs !== undefined) send.timeoutMs = options.timeoutMs;
  const res = await transport.send(route.method, path, send);

  const status = String(res.status);
  const schema = route.responses[status];
  if (schema === undefined) {
    const problem = contractMismatch('ErrorEnvelope', res.body);
    if (problem !== null) {
      throw new UnexpectedResponseError(`${op} returned status ${status}: ${problem}`, res.status, res.body);
    }
    throw new AppApiError(res.status, (res.body as ErrorEnvelope).error, res.retryAfter);
  }
  const expected = replySchema ?? schema;
  const problem = contractMismatch(expected, res.body);
  if (problem !== null) {
    throw new UnexpectedResponseError(`${op} reply: ${problem}`, res.status, res.body);
  }
  return res.body as RouteTypes[Op]['reply'];
}

function contractMismatchQuery(route: RouteFacts, request: unknown): string | null {
  if (typeof request !== 'object' || request === null || Array.isArray(request)) {
    return 'query parameters must be an object';
  }
  for (const name of Object.keys(request)) {
    if (!route.query.includes(name)) return `unknown query parameter ${name}`;
  }
  return null;
}

/** The reply schema name of one action of an action route, from `x-lastdb-action-replies`. */
export function actionReplySchema(op: keyof ActionReplies, action: string): string {
  const table = ACTION_REPLY_SCHEMAS[op] as { readonly [action: string]: string } | undefined;
  const name = table?.[action];
  if (name === undefined) throw new UnexpectedResponseError(`${op} has no action ${action}`, 0, action);
  return name;
}
