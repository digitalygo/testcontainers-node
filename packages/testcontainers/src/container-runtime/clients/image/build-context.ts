import { type Dirent, existsSync, promises as fs } from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";
import dockerIgnore from "@balena/dockerignore";
import tar from "tar-fs";

// Native contexts must remain stable during validation and packing. A concurrent
// writer with the same filesystem privileges could replace a checked component.
export async function nativeContext(context: string, dockerfile: string) {
  const root = await fs.realpath(context);
  const files = await listContextEntries(root, true);
  if (!files.includes(dockerfile)) {
    throw new Error("Native Podman requires a regular Dockerfile inside the build context");
  }
  return { root, files };
}

export async function packContext(
  context: string,
  dockerfileName = "Dockerfile",
  nativeFiles?: string[]
): Promise<Readable> {
  const dockerIgnoreFilePath = path.join(context, ".dockerignore");
  if (nativeFiles ? !nativeFiles.includes(".dockerignore") : !existsSync(dockerIgnoreFilePath)) {
    return Readable.from(tar.pack(context, {}));
  }

  const instance = dockerIgnore({ ignorecase: false });
  instance.add(await fs.readFile(dockerIgnoreFilePath, "utf-8"));
  const entries = instance.filter(
    nativeFiles ?? (await listContextEntries(context)).map((file) => file.replace(/\\/gu, "/"))
  );
  const dockerfilePath = nativeFiles ? dockerfileName : path.normalize(dockerfileName).replace(/\\/gu, "/");
  if (!entries.includes(dockerfilePath)) {
    entries.push(dockerfilePath);
  }
  return Readable.from(tar.pack(context, { entries }));
}

async function listContextEntries(context: string, native = false): Promise<string[]> {
  const entries: string[] = [];
  const directoriesToVisit = [""];
  while (directoriesToVisit.length > 0) {
    const directory = directoriesToVisit.pop();
    if (directory === undefined) {
      continue;
    }
    const absoluteDirectory = directory.length > 0 ? path.join(context, directory) : context;
    const directoryEntries = await fs.readdir(absoluteDirectory, { withFileTypes: true });
    for (const directoryEntry of directoryEntries) {
      const relativeEntry = path.join(directory, directoryEntry.name);
      if (native) {
        validateEntry(relativeEntry, directoryEntry);
      }
      if (directoryEntry.isDirectory()) {
        directoriesToVisit.push(relativeEntry);
      } else {
        entries.push(relativeEntry);
      }
    }
  }
  return entries;
}

function validateEntry(name: string, entry: Dirent): void {
  if (/[\\\uFFFD]/u.test(name) || (!entry.isFile() && (!entry.isDirectory() || name === ".dockerignore"))) {
    throw new Error("Native Podman requires unambiguous regular files and directories inside the build context");
  }
}
