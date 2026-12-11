// `roundtrip` runs every step of the example against a real node and checks each answer.
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import type { LastDbClient } from '@lastdb/app-sdk';
import { addNotes, download, listKeys, listNotebook, listTagged, readNotes, sha256 } from './notes';

function check(ok: boolean, message: string): void {
  if (!ok) throw new Error(`Round trip failed: ${message}`);
}

export async function roundtrip(db: LastDbClient): Promise<void> {
  const run = randomUUID().slice(0, 8);
  const work = join(process.env.LASTDB_APP_DATA ?? process.env.TMPDIR ?? '/tmp', `roundtrip-${run}`);
  mkdirSync(work, { recursive: true });
  const source = join(work, 'agenda.txt');
  writeFileSync(source, `Agenda for run ${run}\n`.repeat(200));
  const tag = `ideas-${run}`;
  const [trip, home] = [`trip-${run}`, `home-${run}`];

  // 1. One batched write: four notes in two notebooks. One carries a file.
  const keys = await addNotes(db, [
    { notebook: trip, title: 'Pack the bags', tag },
    { notebook: trip, title: 'Book the train' },
    { notebook: trip, title: 'Agenda', tag: `todo-${run}`, file: { path: source, name: 'agenda.txt', media_type: 'text/plain' } },
    { notebook: home, title: 'Water the plants', tag },
  ]);
  console.log(`wrote ${keys.length} notes in one request`);

  // 2. A range read under one hash lists a notebook in range order.
  const notebook = await listNotebook(db, trip);
  const ranges = notebook.map((note) => note.key.range ?? '');
  check(notebook.length === 3, `expected 3 notes in ${trip}, found ${notebook.length}`);
  check(ranges.join() === [...ranges].sort().join(), 'the notebook is not in range order');
  console.log(`notebook ${trip}: ${notebook.map((n) => String(n.record['note_title'])).join(', ')}`);

  // 3. The alternate key finds a tag across notebooks.
  const tagged = await listTagged(db, tag);
  check(tagged.length === 2, `expected 2 notes tagged ${tag}, found ${tagged.length}`);
  check(new Set(tagged.map((n) => n.key.hash)).size === 2, 'the tag did not reach both notebooks');
  console.log(`tag ${tag}: ${tagged.length} notes from 2 notebooks`);

  // 4. There is no filter on a field value: list the keys, then read by key in a batch.
  const listed = await listKeys(db);
  const ours = listed.filter((key) => keys.some((k) => k.hash === key.hash && k.range === key.range));
  check(ours.length === keys.length, `the key list holds ${ours.length} of ${keys.length} new notes`);
  const read = await readNotes(db, ours);
  check(read.length === keys.length, 'a batch read by key lost a note');
  console.log(`listed ${listed.length} keys, then read ${read.length} notes by key in one request`);

  // 5. The attached file comes back byte for byte.
  const withFile = notebook.find((note) => note.file !== null);
  check(withFile !== undefined, 'no note reports its file');
  const copy = await download(db, withFile!.key, join(work, 'downloaded'));
  check(sha256(copy) === sha256(source), 'the downloaded file differs from the original');
  console.log(`downloaded ${withFile!.file!.name}: ${withFile!.file!.size} bytes, same SHA-256`);

  rmSync(work, { recursive: true, force: true });
  console.log('notes-with-files round trip ok');
}
