import { randomBytes } from "node:crypto";
import type { Action } from "./ownership";

const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

function ulid(): string {
  const bytes = randomBytes(16);
  bytes.writeUIntBE(Date.now(), 0, 6);
  let value = BigInt(`0x${bytes.toString("hex")}`);
  let result = "";
  for (let i = 0; i < 26; i++) {
    result = alphabet[Number(value & 31n)] + result;
    value >>= 5n;
  }
  return result;
}

export async function allocate(
  kind: "networks" | "volumes",
  run: (action: Action) => Promise<string>,
  labels?: Record<string, string>,
  signal?: AbortSignal
) {
  for (let attempt = 0; attempt < 3; attempt++) {
    signal?.throwIfAborted();
    const name = `tc-${ulid()}`;
    const id = await run({ op: "allocate", kind, name, labels });
    if (id) {
      return { id, name };
    }
  }
  throw new Error(`Podman ${kind} name collision limit reached`);
}
