import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { nativeContext } from "../clients/image/build-context";
import { type Build, buildImage, buildTag, validateDockerfile } from "./build";
import { UnresolvedMutation, withNames } from "./name-lock";
import { localTag, type Pull, pullImage } from "./pull";
import { type Libpod, LibpodError, LostResponse } from "./transport";

type Kind = "containers" | "networks" | "volumes";
type Reservation = { kind: Kind | "images"; name: string; token: string; id?: string; created?: string };
type Labels = Record<string, string>;
type Inspection = {
  Id?: string;
  id?: string;
  Name?: string;
  name?: string;
  Config?: { Labels?: Labels };
  Labels?: Labels;
  labels?: Labels;
  CreatedAt?: string;
  RepoTags?: string[];
  State?: { Running: boolean };
};

export type Action =
  | Build
  | Pull
  | {
      op: "create";
      kind: Kind;
      name: string;
      spec: Record<string, unknown> & { volumes?: { Name: string }[] };
      labels?: Labels;
    }
  | { op: "remove" | "start" | "stop" | "restart"; kind: "containers" | "networks"; id: string; timeout?: number };

const owner = "org.testcontainers.libpod.owner";

export function resourceName(value: string): string {
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(value)) {
    throw new Error("Invalid Podman resource name");
  }
  return value;
}

export function resourceId(value: string): string {
  if (!/^[0-9a-f]{64}$/.test(value)) {
    throw new Error("Invalid Podman resource ID");
  }
  return value;
}

function matchesName({ kind, name }: Pick<Reservation, "kind" | "name">, info: Inspection): boolean {
  if (kind === "images") {
    const tags = info.RepoTags;
    return Array.isArray(tags) && tags.every((tag) => typeof tag === "string") && tags.includes(name);
  }
  return (info.Name ?? info.name) === name;
}

export class Ownership {
  private readonly reservations = new Set<Reservation>();
  private readonly pending = new Map<string, Promise<string>>();
  private drain?: Promise<void>;

  constructor(private readonly api: Libpod) {}

  async dispatch(action: Action): Promise<string> {
    if (this.drain) {
      throw new Error("Podman session closed");
    }
    const key =
      action.op === "build" || action.op === "pull"
        ? `images/${action.op === "build" ? buildTag(action.name) : action.name}`
        : `${action.kind}/${action.op === "create" ? resourceName(action.name) : resourceId(action.id)}`;
    if (action.op === "build" && this.pending.has(key)) {
      throw new Error("Podman image build already in progress");
    }
    const previous = this.pending.get(key);
    const run = () => this.execute(action);
    const task = previous ? previous.then(run, run) : run();
    this.pending.set(key, task);
    try {
      return await task;
    } finally {
      if (this.pending.get(key) === task) {
        this.pending.delete(key);
      }
    }
  }

  private async execute(action: Action): Promise<string> {
    if (action.op === "pull") {
      if (localTag(action.reference) !== action.name) {
        throw new Error("Invalid Podman pull tag");
      }
      return withNames([`images/${action.name}`], () => this.pull(action));
    }
    if (action.op === "build") {
      return withNames([`images/${action.name}`], () => this.build(action));
    }
    if (action.op === "create") {
      if (action.kind === "volumes") {
        return withNames([`volumes/${action.name}`], () => this.create(action));
      }
      const volumes = action.kind === "containers" ? (action.spec.volumes ?? []) : [];
      const names = [...new Set(volumes.map(({ Name }) => resourceName(Name)))].sort();
      return withNames(
        names.map((name) => `volumes/${name}`),
        async () => {
          for (const name of names) {
            await this.create({ op: "create", kind: "volumes", name, spec: {} });
          }
          return this.create(action);
        }
      );
    }
    const entry = [...this.reservations].find(({ kind, id }) => kind === action.kind && id === action.id);
    if (!entry || !(await this.verify(entry))) {
      throw new Error("Podman ownership check failed");
    }
    if (action.op === "remove") {
      await this.remove(entry);
    } else {
      await this.api.json(`containers/${entry.id}/${action.op}`, {
        method: "POST",
        query: { timeout: action.timeout },
      });
    }
    return action.id;
  }

  private async pull(action: Pull): Promise<string> {
    const inspect = async () => {
      const image = await this.api.lookup<Inspection>(`images/${action.name}/json`);
      if (image === undefined) {
        return;
      }
      if (
        !image ||
        !matchesName(action, image) ||
        [image.Labels, image.labels, image.Config?.Labels].some((labels) => labels?.[owner] !== undefined)
      ) {
        throw new Error("Cannot replace a managed or unverifiable Podman image");
      }
      return resourceId(image.Id ?? image.id ?? "");
    };
    const before = await inspect();
    if (before && !action.force && action.reference === action.name) {
      return before;
    }
    // Pull has no ownership token. Only a new binding proves a lost request
    // committed. An unchanged tag or a transient 404 cannot release the lock.
    return this.reconcile(
      "pull",
      () => pullImage(this.api, action),
      async () => {
        const after = await inspect();
        return !!after && before !== after;
      }
    );
  }

  private async build(action: Build): Promise<string> {
    const { kind, name } = action;
    const dockerfile = validateDockerfile(action.dockerfile);
    const { root, files } = await nativeContext(action.context, dockerfile);
    if ((await this.api.lookup(`images/${name}/json`)) !== undefined) {
      throw new Error("Podman image already exists");
    }
    const entry: Reservation = { kind, name, token: randomUUID() };
    if (action.deleteOnExit !== false) {
      this.reservations.add(entry);
    }
    entry.id = await this.mutate(entry, "create", () =>
      buildImage(this.api, { ...action, context: root, dockerfile }, { ...action.labels, [owner]: entry.token }, files)
    );
    if (!(await this.verify(entry))) {
      throw new Error("Podman build ownership check failed");
    }
    return entry.id;
  }

  private async volume(name: string): Promise<Inspection | undefined> {
    const existing = await this.api.lookup<Inspection>(`volumes/${name}/json`);
    if (existing !== undefined && existing?.Name !== name) {
      throw new Error("Unexpected Podman volume name");
    }
    return existing;
  }

  private async resolveConflict(entry: Reservation, error: unknown): Promise<string> {
    if (error instanceof LibpodError && error.status === 409) {
      this.reservations.delete(entry);
    }
    // Libpod 5.4.2 reports NewVolume name collisions as HTTP 500, not 409.
    if (entry.kind === "volumes" && error instanceof LibpodError && [409, 500].includes(error.status)) {
      const existing = await this.volume(entry.name);
      if (existing && existing.Labels?.[owner] !== entry.token) {
        this.reservations.delete(entry);
        return entry.name;
      }
    }
    throw error;
  }

  private async create({ kind, name, spec, labels }: Extract<Action, { op: "create" }>): Promise<string> {
    if (kind === "volumes" && (await this.volume(name))) {
      return name;
    }
    const entry: Reservation = { kind, name, token: randomUUID() };
    const metadata = { ...labels, [owner]: entry.token };
    const body =
      kind === "volumes"
        ? { Name: name, Labels: metadata, IgnoreIfExists: false }
        : { ...spec, name, labels: metadata };
    this.reservations.add(entry);
    let receipt: Inspection;
    try {
      const post = () => this.api.json<Inspection>(`${kind}/create`, { method: "POST", body });
      receipt = kind === "containers" && spec.volumes?.length ? await this.mutate(entry, "create", post) : await post();
    } catch (error) {
      return this.resolveConflict(entry, error);
    }
    this.recordReceipt(entry, receipt);
    if (!(await this.verify(entry)) || !entry.id) {
      throw new Error("Podman create ownership check failed");
    }
    return entry.id;
  }

  private recordReceipt(entry: Reservation, receipt: Inspection) {
    if (entry.kind === "containers") {
      entry.id = resourceId(receipt.Id ?? "");
    } else if ((receipt.Name ?? receipt.name) !== entry.name) {
      throw new Error("Unexpected Podman create receipt");
    }
    if (entry.kind === "networks" && receipt.id) {
      entry.id = resourceId(receipt.id);
    }
    if (entry.kind === "volumes") {
      entry.created = receipt.CreatedAt;
    }
  }

  private async verify(
    entry: Reservation,
    key = entry.kind === "images" ? entry.name : (entry.id ?? entry.name)
  ): Promise<Inspection | undefined> {
    const { kind, id, name, token } = entry;
    const info = await this.api.lookup<Inspection>(`${kind}/${key}/json`);
    if (info === undefined) {
      return undefined;
    }
    const labels = info.Config?.Labels ?? info.labels ?? info.Labels;
    const actual = kind === "volumes" ? info.Name : (info.Id ?? info.id);
    if (
      !matchesName(entry, info) ||
      labels?.[owner] !== token ||
      !actual ||
      (id && actual !== id) ||
      (kind === "volumes" && (!info.CreatedAt || !Number.isFinite(Date.parse(info.CreatedAt)))) ||
      (entry.created && entry.created !== info.CreatedAt)
    ) {
      throw new Error("Podman ownership mismatch");
    }
    entry.id = kind === "volumes" ? name : resourceId(actual);
    entry.created = info.CreatedAt;
    return info;
  }

  private async mutate<T>(entry: Reservation, operation: "create" | "remove", request: () => Promise<T>): Promise<T> {
    return this.reconcile(operation, request, async () => !!(await this.verify(entry)) === (operation === "create"));
  }

  private async reconcile<T>(
    operation: string,
    request: () => Promise<T>,
    committed: () => Promise<boolean>
  ): Promise<T> {
    try {
      return await request();
    } catch (error) {
      if (
        !(
          error instanceof LostResponse ||
          (error instanceof LibpodError && (error.status === 408 || error.status >= 500))
        )
      ) {
        throw error;
      }
      // Only a matching creation or disappearance of the previously verified
      // binding proves completion. A failed lookup is not evidence of absence.
      const deadline = performance.now() + 30000;
      do {
        if (await committed().catch(() => false)) {
          throw error;
        }
        await delay(500);
      } while (performance.now() < deadline);
      throw new UnresolvedMutation(`Podman ${operation} outcome unknown; name reserved`, { cause: error });
    }
  }

  private async remove(entry: Reservation): Promise<void> {
    type Report = { Err?: unknown; Error?: unknown; error?: unknown; Errors?: unknown[] };
    // Libpod 5.4.2 NetworkRm checks attachments by name, not ID. The socket administrator is trusted
    // not to replace names between verification and DELETE. Volumes have no immutable ID.
    if (entry.kind === "networks" && !(await this.verify(entry, entry.name))) {
      throw new Error("Podman network name no longer resolves");
    }
    const target = entry.kind === "networks" ? entry.name : entry.id;
    // Only the batch endpoint supports noprune. Pass exactly the verified tag, never its image ID.
    const request = () =>
      entry.kind === "images"
        ? this.api.json<Report>("images/remove", {
            method: "DELETE",
            query: { images: entry.name, noprune: true },
          })
        : this.api.json<Report | Report[]>(`${entry.kind}/${target}`, { method: "DELETE" });
    const reports =
      entry.kind === "images" || entry.kind === "volumes"
        ? await this.mutate(entry, "remove", request)
        : await request();
    if ([reports].flat().some((report) => report?.Err || report?.Error || report?.error || report?.Errors?.length)) {
      throw new Error("Podman failed to remove resource");
    }
    if (await this.verify(entry)) {
      throw new Error("Podman resource still present");
    }
    this.reservations.delete(entry);
  }

  private async reclaim(entry: Reservation): Promise<void> {
    const recovered = !entry.id;
    const info = await this.verify(entry);
    if (!info) {
      if (entry.id) {
        this.reservations.delete(entry);
      }
      return;
    }
    if (recovered && entry.kind === "networks" && !(await this.verify(entry))) {
      return;
    }
    if (entry.kind === "containers" && info.State?.Running) {
      await this.api.json(`containers/${entry.id}/stop`, { method: "POST", query: { timeout: 1 } });
      if (!(await this.verify(entry))) {
        return;
      }
    }
    await this.remove(entry);
  }

  cleanup(): Promise<void> {
    this.drain ??= this.finish();
    return this.drain;
  }

  private async finish(): Promise<void> {
    await Promise.allSettled(this.pending.values());
    const deadline = Date.now() + 30000;
    while (this.reservations.size && Date.now() < deadline) {
      for (const kind of ["containers", "networks", "volumes", "images"]) {
        const entries = [...this.reservations].filter((entry) => entry.kind === kind);
        await Promise.allSettled(
          entries.map((entry) =>
            kind === "volumes" || kind === "images"
              ? withNames([`${kind}/${entry.name}`], () => this.reclaim(entry))
              : this.reclaim(entry)
          )
        );
      }
      if (this.reservations.size) {
        await delay(500);
      }
    }
  }
}
