import { type ChildProcess, fork } from "node:child_process";
import type { Action } from "./ownership";

type Reply = { id: number; result: string; error?: string };

export class Session {
  private readonly child: ChildProcess;
  private readonly pending = new Map<number, (reply: Reply) => void>();
  private sequence = 0;
  private closed = false;
  private readonly ready: Promise<string>;

  constructor(socket: string, helper = require.resolve("./helper.js")) {
    this.child = fork(helper, [socket], {
      detached: true,
      stdio: ["ignore", "ignore", "ignore", "ipc"],
      env: {},
      execArgv: [],
    });
    this.child.unref();
    this.child.on("message", (reply: Reply) => this.pending.get(reply.id)?.(reply));
    this.child.on("error", () => this.close());
    this.child.on("disconnect", () => this.close());
    this.ready = this.receive(0);
  }

  close() {
    this.closed = true;
    if (this.child.connected) {
      this.child.disconnect();
    }
    for (const [id, finish] of this.pending) {
      finish({ id, result: "", error: "Podman cleanup helper unavailable" });
    }
  }

  private receive(id: number, timeout = 20000): Promise<string> {
    this.child.channel?.ref();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => this.close(), timeout);
      this.pending.set(id, ({ result, error }) => {
        clearTimeout(timer);
        this.pending.delete(id);
        if (!this.pending.size) {
          this.child.channel?.unref();
        }
        if (error) {
          reject(new Error(error));
        } else {
          resolve(result);
        }
      });
    });
  }

  async run(action: Action): Promise<string> {
    if ((await this.ready) !== "ready" || this.closed || !this.child.connected) {
      throw new Error("Podman cleanup helper unavailable");
    }
    const id = ++this.sequence;
    const result = this.receive(id, action.kind === "images" ? 180000 : 65000);
    try {
      this.child.send({ id, action }, (error) => {
        if (error) {
          this.close();
        }
      });
    } catch {
      this.close();
    }
    return result;
  }
}
