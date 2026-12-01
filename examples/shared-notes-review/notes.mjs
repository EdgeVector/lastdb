import { connect } from '@lastdb/app-sdk';

const appId = 'sharednotes';
const database = process.env.LASTDB_DEV_DATABASE_ID;
if (!database) throw new Error('Start this app with lastdb dev exec in an Org session.');
const db = await connect({ appId, databaseId: database });
const [action, id = 'welcome', ...words] = process.argv.slice(2);
const schema = 'sharednotes/Note';
const key = { hash: id };

async function note(includeDatabase = true) {
  const [page] = await db.read([{ ...(includeDatabase ? {database} : {}), schema, key }]);
  if (!('records' in page)) throw Object.assign(new Error(page.error.message), {code: page.error.code});
  return page.records[0];
}

async function run() {
  switch (action) {
    case 'init':
      await db.databases({ action: 'declare_schema', database, app_id: appId, schema: {
        name: 'Note', descriptive_name: 'Shared note', purpose_statement: 'A note for this org.',
        schema_type: 'Hash', record_keys: { primary: {kind: 'hash'}, alternates: {} },
        fields: ['text'], field_types: {text: 'String'}, field_descriptions: {text: 'Note text.'},
      }});
      return 'ready';
    case 'show':
    case 'show-default':
      return (await note(action === 'show'))?.record.text ?? null;
    case 'write':
      return db.write([{database, schema, op: 'create', key, record: {text: words.join(' ')}}]);
    case 'edit': {
      const old = await note();
      if (!old) throw new Error('Note does not exist on this node.');
      return db.write([{database, schema, op: 'replace', key, revision: old.revision, record: {text: words.join(' ')}}]);
    }
    case 'status':
      return (await db.getWriteStatus(id)).status;
    default:
      throw new Error('Use init, show <id>, write <id> <text>, edit <id> <text>, or status <mutation-id>.');
  }
}

try {
  console.log(JSON.stringify(await run()));
} catch (error) {
  console.error(JSON.stringify({code: error.code, status: error.status, message: error.message}));
  process.exitCode = 1;
}
