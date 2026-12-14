import { type Action, Ownership } from "./ownership";
import { Libpod } from "./transport";

const api = new Libpod(process.argv[2]);
const ownership = new Ownership(api);
let ready = false;

function close() {
  ready = false;
  if (process.connected) {
    process.disconnect();
  }
  void ownership.cleanup();
}

function reply(id: number, result?: string, error?: string) {
  if (process.connected) {
    process.send?.({ id, result, error }, (err: Error | null) => {
      if (err) {
        close();
      }
    });
  }
}

process.once("disconnect", close);
process.on("message", ({ id, action }: { id: number; action: Action }) => {
  if (!ready) {
    reply(id, undefined, "Podman cleanup helper unavailable");
    return;
  }
  ownership.dispatch(action).then(
    (result) => reply(id, result),
    (error: Error) => reply(id, undefined, error.message)
  );
});

api.info().then(
  () => {
    if (process.connected) {
      ready = true;
      reply(0, "ready");
    }
  },
  () => {
    reply(0, undefined, "Podman cleanup helper failed rootless verification");
    close();
  }
);
