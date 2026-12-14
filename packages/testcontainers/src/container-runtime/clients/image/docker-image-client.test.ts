import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough, type Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import type Dockerode from "dockerode";
import tar from "tar-fs";
import { DockerImageClient } from "./docker-image-client";

it("passes a filtered tar and selected Dockerfile to Dockerode and waits for the build stream", async () => {
  const dir = await mkdtemp(join(tmpdir(), "tc-docker-build-"));
  try {
    const context = join(dir, "context");
    const output = join(dir, "output");
    await mkdir(join(context, "src"), { recursive: true });
    await writeFile(join(context, ".dockerignore"), "src/*\n!src/keep\n");
    await writeFile(join(context, "src/keep"), "included");
    await writeFile(join(context, "src/secret"), "excluded");
    const opts = { t: "probe:test", dockerfile: "src/Containerfile", target: "final", buildargs: { KEY: "value" } };
    await writeFile(join(context, opts.dockerfile), "FROM scratch AS final");
    const stream = new PassThrough();
    const buildImage = vi.fn(async (body: Readable) => {
      await pipeline(body, tar.extract(output));
      stream.end('{"stream":"finished"}\n');
      return stream;
    });
    const client = new DockerImageClient({ buildImage } as unknown as Dockerode, "");
    await client.build(context, opts);
    expect(buildImage).toHaveBeenCalledExactlyOnceWith(expect.anything(), opts);
    expect(stream.readableEnded).toBe(true);
    expect((await readdir(join(output, "src"))).sort()).toEqual(["Containerfile", "keep"]);
    expect(await readFile(join(output, opts.dockerfile), "utf8")).toBe("FROM scratch AS final");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
