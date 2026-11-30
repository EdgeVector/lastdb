/** Read the outcome of one submission this receiving node already sent. */

import { executeAppDatabases } from './appApi.js';
import {
  LASTDB_API_ROUTES,
  scopedApiPath,
  validateDatabaseSelector,
  type ClientContext,
} from './databases.js';
import { RequestRejectedError, UnexpectedResponseError } from './errors.js';
import { sendJsonObject } from './responseParsers.js';
import { isMutationId } from './shareProposal.js';
import type { ShareSubmissionStatus, WriteStatus } from './types.js';

/** Look up this receiver's proposal by the UUID used for submission. */
export async function executeShareSubmissionStatus(
  ctx: ClientContext,
  mutationId: string,
): Promise<ShareSubmissionStatus> {
  if (ctx.databasePath === null || !isMutationId(mutationId)) {
    throw new RequestRejectedError(
      'invalid_request',
      'submission status needs a received database and mutation UUID',
    );
  }
  const body = process.env.LASTDB_APP
    ? await statusThroughExtension(ctx, ctx.databasePath, mutationId)
    : await sendJsonObject(
        ctx.transport,
        'POST',
        scopedApiPath(ctx.databasePath, LASTDB_API_ROUTES.shareSubmissionStatus),
        'submission status',
        ctx.appId,
        { body: { mutationId }, redactBody: true },
      );
  if (body['mutation_id'] === mutationId) {
    const status = body['status'];
    if (status === 'submitted' || status === 'published' || status === 'not_accepted' || status === 'unknown') {
      return { mutationId, status };
    }
  }
  throw new UnexpectedResponseError('received an invalid share submission status', 200, null);
}

async function statusThroughExtension(
  ctx: ClientContext,
  scope: string,
  mutationId: string,
): Promise<Record<string, unknown>> {
  const prefix = `${LASTDB_API_ROUTES.databases}/`;
  if (!scope.startsWith(prefix)) {
    throw new RequestRejectedError(
      'invalid_request',
      'submission status needs a received database and mutation UUID',
    );
  }
  const database = validateDatabaseSelector(scope.slice(prefix.length));
  return executeAppDatabases(ctx, {
    action: 'submission_status',
    database,
    mutationId,
  });
}

/**
 * `write_status`: what became of a write that waits for a node that may decide it, on the
 * selected database or on the personal database when none is selected. `unknown`: this node
 * signed no pending write under that id; a write it applied itself does not wait.
 */
export async function executeWriteStatus(
  ctx: ClientContext,
  mutationId: string,
): Promise<WriteStatus> {
  if (!isMutationId(mutationId)) {
    throw new RequestRejectedError('invalid_request', 'write status needs a mutation UUID');
  }
  const prefix = `${LASTDB_API_ROUTES.databases}/`;
  const scope = ctx.databasePath;
  if (scope !== null && !scope.startsWith(prefix)) {
    throw new RequestRejectedError('invalid_request', 'write status needs a database selector');
  }
  const request: { action: 'write_status'; mutation_id: string; database?: string } = {
    action: 'write_status',
    mutation_id: mutationId,
  };
  if (scope !== null) {
    request.database = validateDatabaseSelector(scope.slice(prefix.length));
  }
  const body: Record<string, unknown> = await executeAppDatabases(ctx, request);
  const status = body['status'];
  if (
    body['mutation_id'] === mutationId &&
    (status === 'pending' || status === 'published' || status === 'not_accepted' || status === 'unknown')
  ) {
    return { mutationId, status };
  }
  throw new UnexpectedResponseError('received an invalid write status', 200, null);
}
