import { parseArgs } from 'node:util';
import { basename } from 'node:path';
import {
  addNotes,
  appId,
  download,
  listKeys,
  listNotebook,
  listTagged,
  open,
  type Note,
} from './notes';
import { roundtrip } from './roundtrip';
import manifest from './lastdb-app.json';

const USAGE = `Usage: ${appId} <command>
  --version
  add <notebook> <title> [--tag TAG] [--file PATH]
  list <notebook>             notes of one notebook, oldest first
  tagged <tag>                notes with a tag, from every notebook
  keys                        the key of every note
  download <notebook> <note-id> <directory>
  roundtrip                   run the whole example and check it`;

function show(notes: Note[]): void {
  for (const { key, record, file } of notes) {
    const attached = file === null ? '' : `  [file ${file.name ?? '?'}, ${file.size} bytes]`;
    console.log(`${key.hash}/${key.range}  ${String(record['note_title'])}${attached}`);
  }
}

const { values, positionals } = parseArgs({
  args: process.argv.slice(2),
  allowPositionals: true,
  options: { version: { type: 'boolean' }, tag: { type: 'string' }, file: { type: 'string' } },
});
const [command, first, second, third] = positionals;

if (values.version) {
  console.log(`${appId} ${manifest.version}`);
} else if (command === 'roundtrip') {
  await roundtrip(await open());
} else if (command === 'add' && first !== undefined && second !== undefined) {
  const file = values.file === undefined ? undefined : { path: values.file, name: basename(values.file) };
  const [key] = await addNotes(await open(), [{ notebook: first, title: second, tag: values.tag, file }]);
  console.log(`${key?.hash}/${key?.range}`);
} else if (command === 'list' && first !== undefined) {
  show(await listNotebook(await open(), first));
} else if (command === 'tagged' && first !== undefined) {
  show(await listTagged(await open(), first));
} else if (command === 'keys') {
  for (const key of await listKeys(await open())) console.log(`${key.hash}/${key.range}`);
} else if (command === 'download' && first !== undefined && second !== undefined && third !== undefined) {
  console.log(await download(await open(), { hash: first, range: second }, third));
} else {
  console.error(USAGE);
  process.exitCode = 2;
}
