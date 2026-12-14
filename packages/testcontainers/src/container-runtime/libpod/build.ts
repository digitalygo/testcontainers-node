import { packContext } from "../clients/image/build-context";
import type { Libpod } from "./transport";

export type Build = {
  op: "build";
  kind: "images";
  name: string;
  context: string;
  dockerfile: string;
  deleteOnExit: boolean;
  registryAuth?: string;
  labels?: Record<string, string>;
  buildargs?: Record<string, string>;
  target?: string;
  nocache?: boolean;
  pull?: boolean;
};

export function buildTag(name: string): string {
  if (!/^localhost\/[a-z0-9]+(?:[._/-][a-z0-9]+)*:[\w][\w.-]{0,127}$/.test(name)) {
    throw new Error("Native Podman builds require an explicit localhost image and tag");
  }
  return name;
}

export function validateDockerfile(dockerfile: string): string {
  if (!/^[\w.-]+(?:\/[\w.-]+)*$/.test(dockerfile) || dockerfile.split("/").some((part) => part === "..")) {
    throw new Error("Native Podman requires a relative Dockerfile inside the build context");
  }
  return dockerfile
    .split("/")
    .filter((part) => part !== ".")
    .join("/");
}

export async function buildImage(
  api: Libpod,
  action: Build,
  labels: Record<string, string>,
  files: string[]
): Promise<string> {
  const { context, name, dockerfile, registryAuth, target, nocache, pull, buildargs } = action;
  const text = await api.response("build", {
    method: "POST",
    query: {
      t: name,
      dockerfile,
      buildargs: JSON.stringify(buildargs),
      labels: JSON.stringify(labels),
      target,
      nocache,
      pull,
      layers: !nocache,
      rm: true,
    },
    body: await packContext(context, dockerfile, files),
    registryAuth,
    timeout: 120000,
  });
  try {
    let last = "";
    for (const line of text.trim().split("\n")) {
      const report = JSON.parse(line);
      if (report.error || report.errorDetail || typeof report.stream !== "string") {
        throw new Error();
      }
      last = report.stream.trim();
    }
    if (/^[0-9a-f]{64}$/.test(last)) {
      return last;
    }
  } catch {
    // Build output can contain private arguments and registry details.
  }
  throw new Error("Podman image build failed or returned an incomplete report");
}
