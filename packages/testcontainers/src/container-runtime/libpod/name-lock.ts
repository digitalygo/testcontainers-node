import { createHash } from "node:crypto";
import { lstat, mkdir, rmdir } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";

export class UnresolvedMutation extends Error {}

async function acquire(path: string, key: string, deadline: number) {
  for (;;) {
    try {
      await mkdir(path, 0o700);
      return;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") {
        throw error;
      }
      if (performance.now() >= deadline) {
        throw new Error(`Podman name busy: ${key}`);
      }
      await delay(25);
    }
  }
}

async function reservationDirectory(): Promise<string> {
  const uid = process.geteuid?.();
  const root = `/run/user/${uid}`;
  const unsafe = new Error(`Native Podman requires a private UID-owned ${root} directory (0700)`);
  if (uid === undefined) {
    throw unsafe;
  }
  for (const path of ["/run", "/run/user", root]) {
    const info = await lstat(path).catch(() => undefined);
    if (
      !info?.isDirectory() ||
      (path === root ? info.uid !== uid || (info.mode & 0o7777) !== 0o700 : info.uid !== 0 || (info.mode & 0o022) !== 0)
    ) {
      throw unsafe;
    }
  }
  return root;
}

// A socket path is not a daemon identity. Coordinate every helper of this UID,
// including those using proxies. Never follow, inspect or steal an existing lock.
export async function withNames<T>(keys: string[], run: () => Promise<T>): Promise<T> {
  if (!keys.length) {
    return run();
  }
  const root = await reservationDirectory();
  const held: string[] = [];
  const deadline = performance.now() + 500;
  try {
    for (const key of keys) {
      const digest = createHash("sha256").update(key).digest("hex");
      const path = `${root}/testcontainers-libpod-${digest}`;
      await acquire(path, key, deadline);
      held.push(path);
    }
    return await run();
  } catch (error) {
    // A disconnected request can still commit. Quarantine rather than letting
    // a later writer rely on a transient 404 or attach to a pending DELETE.
    if (error instanceof UnresolvedMutation) {
      held.length = 0;
    }
    throw error;
  } finally {
    await Promise.all(held.map((path) => rmdir(path)));
  }
}
