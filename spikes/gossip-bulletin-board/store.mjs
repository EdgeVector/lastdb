// A local, durable object provider for the spike. This is not an R2 implementation.
import { createHash } from 'node:crypto';
import { mkdir, open, readFile, readdir, rename } from 'node:fs/promises';
import { dirname, join } from 'node:path';

export const sha256 = value => createHash('sha256').update(value).digest('hex');

async function syncDirectory(path) {
  const directory = await open(path, 'r');
  try { await directory.sync(); } finally { await directory.close(); }
}

async function durableWrite(path, value, flags = 'wx') {
  const file = await open(path, flags, 0o600);
  try {
    await file.writeFile(value);
    await file.sync();
  } finally {
    await file.close();
  }
  await syncDirectory(dirname(path));
}

export class ObjectStore {
  constructor(home) {
    this.home = home;
    this.contactWrites = Promise.resolve();
  }

  async start() {
    await Promise.all(['cards', 'archive'].map(dir => mkdir(join(this.home, dir))));
  }

  async cards() {
    const names = await readdir(join(this.home, 'cards'));
    if (names.length > 16) throw new Error('Spike contact capacity exceeded');
    return Promise.all(names.map(async name =>
      JSON.parse(await readFile(join(this.home, 'cards', name), 'utf8'))));
  }

  async card(writer) {
    try {
      return JSON.parse(await readFile(join(this.home, 'cards', writer), 'utf8'));
    } catch (error) {
      if (error.code === 'ENOENT') return null;
      throw error;
    }
  }

  // Serialize the conditional update on this local provider. R2 needs a real ETag CAS.
  putCard(card) {
    const operation = this.contactWrites.then(async () => {
      const { writer, revision } = card.body;
      const old = await this.card(writer);
      if (old && old.body.revision >= revision) {
        if (JSON.stringify(old) === JSON.stringify(card)) return;
        throw new Error('Stale contact revision');
      }
      const temporary = join(this.home, `card-${writer}.pending`);
      await durableWrite(temporary, JSON.stringify(card));
      await rename(temporary, join(this.home, 'cards', writer));
      await syncDirectory(join(this.home, 'cards'));
    });
    this.contactWrites = operation.catch(() => {});
    return operation;
  }

  async putBytes(text) {
    const fileId = sha256(text);
    const path = join(this.home, 'archive', `${fileId}.data`);
    try {
      await durableWrite(path, text);
    } catch (error) {
      if (error.code !== 'EEXIST' || await readFile(path, 'utf8') !== text) throw error;
    }
    return { fileId, sha256: fileId, bytes: Buffer.byteLength(text) };
  }

  async publish(fileId, publication) {
    const path = join(this.home, 'archive', `${fileId}.publication`);
    try {
      await durableWrite(path, JSON.stringify(publication));
    } catch (error) {
      if (error.code !== 'EEXIST') throw error;
    }
    return JSON.parse(await readFile(path, 'utf8'));
  }

  async log(fileId) {
    const [text, raw] = await Promise.all([
      readFile(join(this.home, 'archive', `${fileId}.data`), 'utf8'),
      readFile(join(this.home, 'archive', `${fileId}.publication`), 'utf8'),
    ]);
    return { text, publication: JSON.parse(raw) };
  }
}
