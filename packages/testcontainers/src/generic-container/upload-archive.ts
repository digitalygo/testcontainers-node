import { createReadStream, promises as fs, type Stats } from "node:fs";
import path from "node:path";
import { addAbortSignal, PassThrough, type Readable } from "node:stream";
import { buffer } from "node:stream/consumers";
import { pipeline } from "node:stream/promises";
import tar from "tar-stream";
import type { ContentToCopy, DirectoryToCopy, FileToCopy } from "../types";

type ArchiveSources = {
  files?: FileToCopy[];
  directories?: DirectoryToCopy[];
  contents?: ContentToCopy[];
};

export async function uploadArchive(
  { files = [], directories = [], contents = [] }: ArchiveSources,
  upload: (archive: Readable) => Promise<void>
): Promise<void> {
  const stats = await Promise.all(files.map(({ source }) => fs.stat(source)));
  const pack = tar.pack();
  const archive = new PassThrough();
  const controller = new AbortController();
  const { signal } = controller;

  async function produce(): Promise<void> {
    for (const [index, file] of files.entries()) {
      await addPath(pack, file, stats[index], signal);
    }
    for (const { content, target, mode } of contents) {
      signal.throwIfAborted();
      const name = fileName(target);
      const data =
        typeof content === "string" || Buffer.isBuffer(content) ? content : await readContent(content, signal);
      signal.throwIfAborted();
      await addEntry(pack, { name, type: "file", mode }, data);
    }
    for (const directory of directories) {
      await addDirectory(pack, directory, signal);
    }
    signal.throwIfAborted();
    pack.finalize();
  }

  const tasks = [pipeline(pack, archive, { signal }), produce(), Promise.resolve().then(() => upload(archive))];
  try {
    await Promise.all(tasks);
  } catch (error) {
    archive.pause();
    controller.abort();
    // A transport that ignores archive destruction must not hold up container cleanup.
    let timer: NodeJS.Timeout | undefined;
    const deadline = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, 5000);
    });
    await Promise.race([Promise.allSettled(tasks), deadline]);
    clearTimeout(timer);
    throw error;
  }
}

function readContent(content: Readable, signal: AbortSignal): Promise<Buffer> {
  // Readable.from may wait for a caller's pending iterator even after destroy().
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    buffer(addAbortSignal(signal, content))
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}

async function addDirectory(
  pack: tar.Pack,
  { source, target, mode }: DirectoryToCopy,
  signal: AbortSignal
): Promise<void> {
  signal.throwIfAborted();
  for (const entry of await fs.readdir(source)) {
    signal.throwIfAborted();
    const child = { source: path.join(source, entry), target: path.posix.join(target, entry), mode };
    const stats = await fs.lstat(child.source);
    await addPath(pack, child, stats, signal);
    if (stats.isDirectory()) {
      await addDirectory(pack, child, signal);
    }
  }
}

async function addPath(pack: tar.Pack, file: FileToCopy, stats: Stats, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  const { source, target } = file;
  const windows = process.platform === "win32";
  const mode = (file.mode ?? (windows && stats.isDirectory() ? 0o755 : stats.mode)) & (windows ? 0o777 : 0o7777);
  const name = fileName(target, stats.isDirectory());
  const header = { name, mode, mtime: stats.mtime };
  if (stats.isFile()) {
    await pipeline(createReadStream(source), pack.entry({ ...header, size: stats.size }), { signal });
  } else if (stats.isDirectory()) {
    await addEntry(pack, { ...header, type: "directory" });
  } else if (stats.isSymbolicLink()) {
    const parent = path.dirname(source);
    const linkname = path.relative(parent, path.resolve(parent, await fs.readlink(source)));
    signal.throwIfAborted();
    await addEntry(pack, { ...header, type: "symlink", linkname });
  }
}

function addEntry(pack: tar.Pack, header: Parameters<tar.Pack["entry"]>[0], data: Buffer | string = ""): Promise<void> {
  return new Promise((resolve, reject) => {
    pack.entry(header, data, (err) => (err ? reject(err) : resolve())).on("error", reject);
  });
}

function fileName(target: string, directory = false): string {
  const name = target
    .replace(/[\\/]+/g, "/")
    .replace(/^\w+:/, "")
    .replace(/^(?:\.\.\/|\/)+/, "");
  if (directory && name) {
    return name.endsWith("/") ? name : `${name}/`;
  }
  if (!name || name.endsWith("/")) {
    throw new Error(`Target "${target}" must be a file path`);
  }
  return name;
}
