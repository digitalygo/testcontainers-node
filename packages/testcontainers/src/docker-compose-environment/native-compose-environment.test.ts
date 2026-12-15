import { DockerComposeEnvironment } from "./docker-compose-environment";

const { up, pull, reaper } = vi.hoisted(() => ({ up: vi.fn(), pull: vi.fn(), reaper: vi.fn() }));

vi.mock("../container-runtime", async () => ({
  ...(await vi.importActual("../container-runtime")),
  getContainerRuntimeClient: async () => ({ provider: "docker", compose: { up, pull } }),
}));
vi.mock("../reaper/reaper", () => ({ getReaper: reaper }));

it("rejects native cancellation on Docker before registration or CLI calls", { concurrent: false }, async () => {
  const compose = new DockerComposeEnvironment("/tmp", "compose.yml");
  await expect(compose.up(undefined, { signal: new AbortController().signal })).rejects.toThrow(
    "only supported with native Podman"
  );
  expect(reaper).not.toHaveBeenCalled();
  expect(pull).not.toHaveBeenCalled();
  expect(up).not.toHaveBeenCalled();
});
