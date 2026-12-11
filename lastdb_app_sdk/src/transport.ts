/**
 * The one hand-written part of the SDK: move the bytes of one HTTP/1.1 request over the node's
 * Unix socket and return the status, the headers and the body. Everything else, from the
 * route table to the retries, is generated from the contract (`client.generated.ts`).
 */

import { request as httpRequest, type IncomingMessage } from 'node:http';

/** One reply: the HTTP status, the headers (lowercase names) and the raw body. */
export interface Reply {
  readonly status: number;
  readonly headers: { readonly [name: string]: string };
  readonly body: Buffer;
}

function flatten(headers: IncomingMessage['headers']): { [name: string]: string } {
  const out: { [name: string]: string } = {};
  for (const [name, value] of Object.entries(headers)) {
    if (value !== undefined) out[name.toLowerCase()] = Array.isArray(value) ? value.join(', ') : value;
  }
  return out;
}

/**
 * Send one request to the socket at `socketPath` and read the whole reply. A connection
 * failure, a timeout, or a reply cut off before its end rejects with an `Error`.
 */
export function send(
  socketPath: string,
  method: 'GET' | 'POST',
  path: string,
  headers: { readonly [name: string]: string },
  body: Uint8Array | undefined,
  timeoutMs: number,
): Promise<Reply> {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return Promise.reject(new Error(`timeoutMs must be a positive number, got ${String(timeoutMs)}`));
  }
  const sent: { [name: string]: string } = { accept: 'application/json', ...headers };
  if (body !== undefined) {
    sent['content-type'] = 'application/json';
    sent['content-length'] = String(body.byteLength);
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    // Bun does not always emit `error` after `req.destroy()` on a unix-socket timeout, so the
    // deadline itself rejects the promise.
    const deadline = setTimeout(() => {
      fail(new Error(`${method} ${path} timed out after ${timeoutMs} ms`));
      req.destroy();
    }, timeoutMs);
    const fail = (error: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(deadline);
      reject(error);
    };
    const req = httpRequest(
      { socketPath, method, path, headers: sent, timeout: timeoutMs },
      (res: IncomingMessage) => {
        const chunks: Buffer[] = [];
        res.on('data', (chunk: Buffer) => chunks.push(chunk));
        res.on('error', fail);
        res.on('close', () => {
          if (!res.complete) fail(new Error(`the reply from ${socketPath}${path} closed before its end`));
        });
        res.on('end', () => {
          if (settled) return;
          settled = true;
          clearTimeout(deadline);
          resolve({ status: res.statusCode ?? 0, headers: flatten(res.headers), body: Buffer.concat(chunks) });
        });
      },
    );
    req.on('timeout', () => req.destroy(new Error(`${method} ${path} timed out after ${timeoutMs} ms`)));
    req.on('error', fail);
    if (body !== undefined) req.write(body);
    req.end();
  });
}
