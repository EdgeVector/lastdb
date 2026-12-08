/**
 * Every app API call of `contracts/snapshots/lastdb-app-api.openapi.json` and the function of this SDK that makes it.
 * `scripts/lints/sdk_interface.py` fails when a call has no row, a row names a call the node no
 * longer serves, or a named function does not exist. `databases.<action>` is one action of
 * `POST /v1/x/databases`; the generic `databases()` sends any of them, and each has a typed request.
 */
export const SDK_CALLS = {
  // sdk-calls:begin
  'read': 'LastDbClient.read',
  'write': 'LastDbClient.write',
  'app_bind': 'LastDbClient.appBind',
  'changes': 'LastDbClient.changes',
  'mailbox': 'LastDbClient.mailbox',
  'databases.list': 'LastDbClient.listDatabases',
  'databases.create': 'LastDbClient.createDatabase',
  'databases.accept': 'LastDbClient.databases',
  'databases.schemas': 'LastDbClient.listSchemas',
  'databases.declare_schema': 'LastDbClient.databases',
  'databases.grant': 'LastDbClient.databases',
  'databases.remove_member': 'LastDbClient.databases',
  'databases.grants': 'LastDbClient.databases',
  'databases.heads': 'LastDbClient.databases',
  'databases.relays': 'LastDbClient.databases',
  'databases.bootstrap_relay': 'LastDbClient.databases',
  'databases.share_link': 'LastDbClient.databases',
  'databases.write_status': 'LastDbClient.getWriteStatus',
  'databases.publication_status': 'LastDbClient.databases',
  // sdk-calls:end
} as const;
