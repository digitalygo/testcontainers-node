import { PassThrough, type Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import type { ContainerLogsOptions } from "dockerode";
import type { ExecOptions, ExecResult } from "../clients/container/types";
import { resourceId } from "./ownership";
import type { Libpod } from "./transport";

function frameLength(header: Buffer) {
  if ((header[0] !== 1 && header[0] !== 2) || header.readUIntBE(1, 3)) {
    throw new Error("Invalid Podman frame");
  }
  return header.readUInt32BE(4);
}

async function* frames(source: AsyncIterable<Buffer>) {
  const header = Buffer.alloc(8);
  let offset = 0;
  let remaining = 0;
  for await (let chunk of source) {
    while (chunk.length) {
      if (!remaining) {
        const bytes = chunk.copy(header, offset);
        chunk = chunk.subarray(bytes);
        offset += bytes;
        if (offset < 8) {
          continue;
        }
        remaining = frameLength(header);
        offset = 0;
        continue;
      }
      const data = chunk.subarray(0, remaining);
      remaining -= data.length;
      chunk = chunk.subarray(data.length);
      yield { stderr: header[0] === 2, data };
    }
  }
  if (offset || remaining) {
    throw new Error("Incomplete Podman frame");
  }
}

export function logs(api: Libpod, id: string, opts?: ContainerLogsOptions): Readable {
  const output = new PassThrough();
  output.setEncoding("utf8");
  const controller = new AbortController();
  output.once("close", () => controller.abort());
  const route = `containers/${resourceId(id)}/logs`;
  async function* read() {
    const source = await api.stream(route, {
      query: {
        follow: opts?.follow ?? true,
        stdout: true,
        stderr: true,
        tail: opts?.tail ?? -1,
        since: opts?.since || undefined,
      },
      signal: controller.signal,
      timeout: 300000,
    });
    try {
      for await (const frame of frames(source)) {
        yield frame.data;
      }
    } catch {
      throw new Error("Podman log stream failed or timed out");
    } finally {
      source.destroy();
    }
  }
  pipeline(read(), output).catch((error) => output.destroy(error));
  return output;
}

export async function exec(
  api: Libpod,
  id: string,
  command: string[],
  opts?: Partial<ExecOptions>
): Promise<ExecResult> {
  const receipt = await api.json<{ Id?: string; ID?: string }>(`containers/${resourceId(id)}/exec`, {
    method: "POST",
    body: {
      Cmd: command,
      AttachStdout: true,
      AttachStderr: true,
      User: opts?.user,
      WorkingDir: opts?.workingDir,
      Env: Object.entries(opts?.env ?? {}).map(([key, value]) => `${key}=${value}`),
    },
  });
  const route = `exec/${resourceId(receipt.Id ?? receipt.ID ?? "")}`;
  const source = await api.stream(`${route}/start`, {
    method: "POST",
    upgrade: true,
    body: { Detach: false, Tty: false },
    timeout: 120000,
  });
  const all: Buffer[] = [];
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  let size = 0;
  try {
    for await (const frame of frames(source)) {
      size += frame.data.length;
      if (size > 16 * 1024 * 1024) {
        throw new Error("Podman exec output too large");
      }
      all.push(frame.data);
      (frame.stderr ? stderr : stdout).push(frame.data);
    }
  } finally {
    source.destroy();
  }
  const status = await api.json<{ Running: boolean; ExitCode: number }>(`${route}/json`);
  if (status.Running || !Number.isInteger(status.ExitCode)) {
    throw new Error("Missing Podman exec exit status");
  }
  return {
    output: Buffer.concat(all).toString(),
    stdout: Buffer.concat(stdout).toString(),
    stderr: Buffer.concat(stderr).toString(),
    exitCode: status.ExitCode,
  };
}
