import { parseArgs } from 'node:util';
import { AppApiError } from '@lastdb/app-sdk';
import { addItem, appId, declare, markDone, readItems, sleep, target, whoAmI, type Item } from './list';
import manifest from './lastdb-app.json';

const USAGE = `Usage: ${appId} <command>
  --version
  whoami                     what this node may do in the shared database
  declare                    place the schema in the shared database (owner)
  add <text>                 add an item
  list [--state open|done] [--min N] [--wait SECONDS]
  done <item-id>             mark an item done`;

function show(items: Item[]): void {
  for (const { key, record } of items) {
    console.log(`${String(record['item_state']).padEnd(4)} ${String(record['item_text'])}  (${key.range})`);
  }
}

/** A person who joined a moment ago has not received the schema or the items yet: ask again until they arrive. */
async function waitFor(read: () => Promise<Item[]>, min: number, seconds: number): Promise<Item[]> {
  const deadline = Date.now() + seconds * 1000;
  for (;;) {
    try {
      const items = await read();
      if (items.length >= min) return items;
    } catch (error) {
      if (Date.now() > deadline) throw error;
    }
    if (Date.now() > deadline) throw new Error(`Fewer than ${min} items arrived in ${seconds} seconds.`);
    await sleep(1000);
  }
}

const { values, positionals } = parseArgs({
  args: process.argv.slice(2),
  allowPositionals: true,
  options: { version: { type: 'boolean' }, state: { type: 'string' }, min: { type: 'string' }, wait: { type: 'string' } },
});
const [command, argument] = positionals;

try {
  if (values.version) {
    console.log(`${appId} ${manifest.version}`);
  } else if (command !== undefined && !['whoami', 'declare', 'add', 'list', 'done'].includes(command)) {
    throw new Error(USAGE);
  } else if (command === undefined) {
    console.error(USAGE);
    process.exitCode = 2;
  } else {
    const { db: pending, database } = target();
    const db = await pending;
    if (command === 'whoami') console.log(await whoAmI(db, database));
    if (command === 'declare') console.log(`declared ${await declare(db, database)}`);
    if (command === 'add' && argument !== undefined) console.log(await addItem(db, database, argument));
    if (command === 'done' && argument !== undefined) await markDone(db, database, argument);
    if (command === 'list') {
      const read = () => readItems(db, database, values.state);
      show(await waitFor(read, Number(values.min ?? 0), Number(values.wait ?? 0)));
    }
  }
} catch (error) {
  // A person who may only read gets code permission_denied from the node.
  console.error(error instanceof AppApiError ? `refused (${error.status} ${error.code}): ${error.message}` : String(error));
  process.exitCode = 1;
}
