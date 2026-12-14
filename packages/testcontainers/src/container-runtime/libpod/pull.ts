import type { Libpod } from "./transport";

export type Pull = {
  op: "pull";
  kind: "images";
  name: string;
  reference: string;
  force: boolean;
  registryAuth?: string;
};

// A short reference can resolve to the same local tag as an explicit build.
export function localTag(reference: string): string | undefined {
  if (!/^[\w.-]+(?::\d+)?(?:\/[\w.-]+)*(?::[\w.-]+)?(?:@[\w.-]+:[a-f\d]+)?$/i.test(reference)) {
    throw new Error("Invalid Podman image reference");
  }
  const [tagged] = reference.split("@");
  const first = tagged.split("/")[0];
  if (tagged.includes("/") && first.toLowerCase() !== "localhost" && /[.:]/.test(first)) {
    return undefined;
  }
  const local = tagged.replace(/^localhost\//i, "");
  return `localhost/${local.includes(":") ? local : `${local}:latest`}`;
}

export async function pullImage(
  api: Libpod,
  { reference, force, registryAuth }: Pick<Pull, "reference" | "force" | "registryAuth">
): Promise<string> {
  const text = await api.response("images/pull", {
    method: "POST",
    query: { reference, policy: force ? "always" : "missing" },
    registryAuth,
    timeout: 120000,
  });
  try {
    const reports = text
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    const id = reports.at(-1)?.id;
    if (!reports.some((report) => report.error) && typeof id === "string" && id) {
      return id;
    }
  } catch {
    // Never expose registry details from a pull report.
  }
  throw new Error("Podman image pull failed or returned an incomplete report");
}
