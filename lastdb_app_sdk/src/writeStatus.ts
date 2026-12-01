/** Read what became of a write that waits for a node that may decide it. */

import { executeAppDatabases } from './appApi.js';
import { LASTDB_API_ROUTES, validateDatabaseSelector, type ClientContext } from './databases.js';
import { RequestRejectedError, UnexpectedResponseError } from './errors.js';
import type { WriteStatus } from './types.js';

const UUID_LOWERCASE = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const NIL_UUID = '00000000-0000-0000-0000-000000000000';

/** A non-nil lowercase hyphenated UUID: the id of a write that waits. */
function isMutationId(id: string): boolean {
  return id.length === 36 && UUID_LOWERCASE.test(id) && id !== NIL_UUID;
}

/**
 * `write_status`: what became of a write that waits for a node that may decide it, on the
 * selected database, or on the default database when none is selected. `unknown`: this node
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
