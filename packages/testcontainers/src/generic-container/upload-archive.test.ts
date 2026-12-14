import { EventEmitter, once } from "node:events";
import { ReadStream } from "node:fs";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { Readable, Writable } from "node:stream";
import { buffer } from "node:stream/consumers";
import { pipeline } from "node:stream/promises";
import { setImmediate } from "node:timers/promises";
import tar from "tar-stream";
import { uploadArchive } from "./upload-archive";

async function entries(sources: Parameters<typeof uploadArchive>[0]) {
  const result: { header: tar.Header; data: Buffer }[] = [];
  await uploadArchive(sources, async (archive) => {
    const extract = tar.extract();
    const read = async () => {
      for await (const entry of extract) {
        result.push({ header: entry.header, data: await buffer(entry) });
      }
    };
    await Promise.all([pipeline(archive, extract), read()]);
  });
  return result;
}

it.skipIf(process.platform === "win32")(
  "preserves directory link metadata but follows individual file links",
  async ({ onTestFinished }) => {
    const source = await mkdtemp(path.join(os.tmpdir(), "copy-"));
    onTestFinished(() => rm(source, { recursive: true }));
    const file = path.join(source, "abc");
    await writeFile(file, "hello");
    await mkdir(path.join(source, "nest"));
    await symlink(file, path.join(source, "absolute"));
    await symlink(file, path.join(source, "nest", "contained"));
    await symlink("./nest/../abc", path.join(source, "relative"));
    await symlink(".", path.join(source, "dot"));
    await symlink("./missing", path.join(source, "dangling"));
    const result = await entries({
      files: [{ source: path.join(source, "absolute"), target: "C:\\tmp\\file", mode: 0o750 }],
      contents: [{ target: "/tmp/abc", content: Readable.from(["first"]) }],
      directories: [{ source, target: "/tmp", mode: 0o755 }],
    });
    expect(result.slice(0, 3)).toMatchObject([
      { header: { name: "tmp/file", type: "file", mode: 0o750 }, data: Buffer.from("hello") },
      { header: { name: "tmp/abc", mode: 0o644 }, data: Buffer.from("first") },
      { header: { name: "tmp/abc", mode: 0o755 }, data: Buffer.from("hello") },
    ]);
    expect(result.every(({ header }) => header.uid === 0 && header.gid === 0)).toBe(true);
    const links = result.map(({ header }) => header).filter(({ type }) => type === "symlink");
    expect(links).toMatchObject([
      { name: "tmp/absolute", linkname: "abc" },
      { name: "tmp/dangling", linkname: "missing" },
      { name: "tmp/dot", linkname: null },
      { name: "tmp/nest/contained", linkname: "../abc" },
      { name: "tmp/relative", linkname: "abc" },
    ]);
  }
);

it("includes only the directory header for a directory passed as a file", async () => {
  const result = await entries({ files: [{ source: __dirname, target: "tmp/empty/" }] });
  expect(result).toMatchObject([{ header: { name: "tmp/empty/", type: "directory" } }]);
});

it("rejects missing directories and invalid file destinations", async () => {
  const source = path.join(__dirname, "missing");
  await expect(entries({ directories: [{ source, target: "tmp" }] })).rejects.toThrow("ENOENT");
  await expect(entries({ contents: [{ target: "tmp/", content: "hello" }] })).rejects.toThrow("file path");
});

// npm test -- upload-archive.test.ts checks two sequential inputs, one failure at most and acknowledgement
// after EOF. At either active read, upload failure can precede caller teardown. Separate traces below cover
// one backpressured file, delayed transport settlement on either failure and the cleanup deadline.
function traces(completed = 0): { completed: number; failure?: string }[] {
  if (completed === 2) {
    return [{ completed }, { completed, failure: "upload" }];
  }
  return [
    { completed, failure: "source" },
    { completed, failure: "upload" },
    { completed, failure: "deferred" },
    ...traces(completed + 1),
  ];
}

it.each(traces())("settles both sides after $completed entries, failure: $failure", async ({ completed, failure }) => {
  const started: number[] = [];
  const error = new Error(failure);
  const gate = new EventEmitter();
  async function* deferred() {
    started.push(completed);
    gate.emit("blocked");
    await once(gate, "release");
    yield "late";
  }
  function input(index: number) {
    if (failure === "deferred" && index === completed) {
      return Readable.from(deferred());
    }
    return new Readable({
      read() {
        started.push(index);
        if (index < completed) {
          this.push(Buffer.from("hello"));
          this.push(null);
        } else if (failure === "source") {
          this.destroy(error);
        } else {
          gate.emit("blocked");
        }
      },
    });
  }
  const contents = [0, 1].map((index) => ({ target: `entry-${index}`, content: input(index) }));
  const blocked = failure !== "source" && completed < contents.length ? once(gate, "blocked") : undefined;
  let emittedAfterAbort = false;
  let ended = false;
  const upload = uploadArchive({ contents }, async (archive) => {
    if (blocked) {
      archive.resume();
      await blocked;
      archive.on("data", () => {
        emittedAfterAbort ||= archive.destroyed || contents[completed].content.destroyed;
      });
      throw error;
    }
    await buffer(archive);
    ended = true;
    if (failure === "upload") {
      throw error;
    }
  });
  if (failure === "deferred") {
    const result = upload.catch((reason) => reason);
    try {
      await setImmediate();
      expect(await Promise.race([result, "pending"])).toBe(error);
      expect(contents[completed].content.closed).toBe(false);
    } finally {
      gate.emit("release");
      await result;
      await setImmediate();
    }
  } else if (failure) {
    await expect(upload).rejects.toBe(error);
  } else {
    await expect(upload).resolves.toBeUndefined();
  }
  expect(emittedAfterAbort).toBe(false);
  expect(ended).toBe(completed === contents.length);
  expect(started).toEqual(completed === 0 ? [0] : [0, 1]);
  expect(started.every((index) => contents[index].content.destroyed)).toBe(true);
});

it("closes an active file before rejecting a failed upload", { concurrent: false }, async ({ onTestFinished }) => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "copy-"));
  onTestFinished(() => rm(dir, { recursive: true }));
  const source = path.join(dir, "file");
  await writeFile(source, Buffer.alloc(1024 * 1024));
  const pipe = vi.spyOn(ReadStream.prototype, "pipe");
  onTestFinished(() => {
    pipe.mockRestore();
  });
  const error = new Error("upload");
  const upload = uploadArchive({ files: [{ source, target: "file" }] }, async (archive) => {
    for await (const _chunk of archive.iterator({ destroyOnReturn: false })) {
      const file = pipe.mock.contexts[0] as ReadStream;
      if (file.bytesRead > 0) {
        expect(file.closed).toBe(false);
        throw error;
      }
    }
  });
  await expect(upload).rejects.toBe(error);
  const file = pipe.mock.contexts[0] as ReadStream;
  expect(file.closed).toBe(true);
  expect(file.bytesRead).toBeLessThan(1024 * 1024);
});

it.each(["source", "second source", "upload"])("waits for the transport after %s failure", async (failure) => {
  const error = new Error(failure);
  const content = new Readable({
    read() {
      if (failure !== "upload") {
        this.destroy(error);
      }
    },
  });
  const contents = inputsUntilFailure(content, failure === "second source" ? 1 : 0);
  const gate = new EventEmitter();
  const ready = once(gate, "cleanup");
  const events: string[] = [];
  const result = uploadArchive({ contents }, async (archive) => {
    archive.once("close", () => events.push("closed"));
    try {
      if (failure === "upload") {
        throw error;
      }
      await pipeline(
        Readable.from(archive),
        new Writable({
          write(_chunk, _encoding, done) {
            done();
          },
        })
      );
    } finally {
      const release = once(gate, "release");
      gate.emit("cleanup");
      await release;
      events.push("transport");
    }
  }).catch((reason) => {
    events.push("rejection");
    return reason;
  });
  await ready;
  await setImmediate();
  gate.emit("release");
  expect(await result).toBe(error);
  expect(events).toEqual(
    failure === "upload" ? ["transport", "closed", "rejection"] : ["closed", "transport", "rejection"]
  );
});

function inputsUntilFailure(content: Readable, index: number) {
  const inputs = [{ target: "file", content }];
  if (index === 1) {
    inputs.unshift({ target: "first", content: Readable.from(["hello"]) });
  }
  return inputs;
}

it.each([0, 1])(
  "waits for archive close when transport settles first after source failure at entry %i",
  async (index) => {
    const error = new Error("source");
    const gate = new EventEmitter();
    const settled = once(gate, "settled");
    const events: string[] = [];
    const content = new Readable({
      read() {
        events.push("source");
        this.destroy(error);
      },
    });
    const contents = inputsUntilFailure(content, index);
    const result = uploadArchive({ contents }, async (archive) => {
      archive.once("close", () => events.push("closed"));
      const destroy = archive._destroy.bind(archive);
      archive._destroy = (reason, done) => {
        gate.once("release", () => destroy(reason, done));
        gate.emit("aborted");
      };
      archive.resume();
      await once(gate, "aborted");
      events.push("transport");
      gate.emit("settled");
      throw new Error("transport aborted");
    }).catch((reason) => {
      events.push("rejection");
      return reason;
    });
    try {
      await settled;
      await setImmediate();
      expect(await Promise.race([result, "pending"])).toBe("pending");
    } finally {
      gate.emit("release");
    }
    expect(await result).toBe(error);
    expect(events).toEqual(["source", "transport", "closed", "rejection"]);
  }
);

it("bounds cleanup of a transport that does not settle on abort", { concurrent: false }, async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const gate = new EventEmitter();
  const error = new Error("source");
  const content = new Readable({
    read() {
      this.destroy(error);
    },
  });
  const closed = once(gate, "closed");
  const result = uploadArchive({ contents: [{ target: "file", content }] }, async (archive) => {
    await buffer(archive).catch(() => gate.emit("closed"));
    await once(gate, "release");
    throw new Error("late transport failure");
  }).catch((reason) => reason);
  try {
    await closed;
    await vi.advanceTimersByTimeAsync(4999);
    expect(await Promise.race([result, "pending"])).toBe("pending");
    await vi.advanceTimersByTimeAsync(1);
    expect(await Promise.race([result, "pending"])).toBe(error);
  } finally {
    vi.useRealTimers();
    gate.emit("release");
    await result;
  }
});

it("preserves binary data across backpressure", async () => {
  const content = Buffer.alloc(512 * 1024, 0xff);
  const [entry] = await entries({ contents: [{ content, target: "binary" }] });
  expect(entry.data.equals(content)).toBe(true);
});
