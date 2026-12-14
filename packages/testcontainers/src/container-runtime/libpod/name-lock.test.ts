import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, rmdir } from "node:fs/promises";
import { UnresolvedMutation, withNames } from "./name-lock";

vi.mock("node:fs/promises", async (original) => ({
  ...(await original()),
  lstat: vi.fn(),
  mkdir: vi.fn(),
  rmdir: vi.fn(),
}));

describe("private Podman name reservations", { concurrent: false }, () => {
  const uid = process.geteuid?.() ?? 1;
  const root = `/run/user/${uid}`;
  const key = `volumes/${randomUUID()}`;
  const path = `${root}/testcontainers-libpod-${createHash("sha256").update(key).digest("hex")}`;

  function directories(mode = 0o700, owner = uid, link = false) {
    vi.mocked(lstat).mockImplementation(
      async (name) =>
        ({
          uid: name === root ? owner : 0,
          mode: name === root ? mode : 0o755,
          isDirectory: () => !link,
        }) as Awaited<ReturnType<typeof lstat>>
    );
  }

  it("keeps ambiguous mutations quarantined under the effective UID", async () => {
    directories();
    await expect(
      withNames([key], async () => {
        throw new UnresolvedMutation("pending");
      })
    ).rejects.toThrow("pending");
    expect(mkdir).toHaveBeenCalledWith(path, 0o700);
    expect(rmdir).not.toHaveBeenCalled();
  });

  it.each([
    [0o750, uid, false],
    [0o700, uid + 1, false],
    [0o700, uid, true],
  ] as const)("rejects unsafe runtime directory %s/%s/%s", async (mode, owner, link) => {
    directories(mode, owner, link);
    await expect(withNames([key], async () => undefined)).rejects.toThrow("private");
    expect(mkdir).not.toHaveBeenCalled();
  });
});
