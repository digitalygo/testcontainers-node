import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { LABEL_TESTCONTAINERS_SESSION_ID } from "../../utils/labels";
import { nativeContext } from "../clients/image/build-context";
import { type Build, buildImage, buildTag, validateDockerfile } from "./build";
import { UnresolvedMutation, withNames } from "./name-lock";
import { localTag, type Pull, pullImage } from "./pull";
import { type Libpod, LibpodError, LostResponse, parseJson } from "./transport";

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
  created?: string;
  RepoTags?: string[];
  State?: { Running: boolean };
};

export type Action =
  | Build
  | Pull
  | { op: "allocate"; kind: "networks" | "volumes"; name: string; labels?: Labels }
  | {
      op: "create";
      kind: "containers" | "networks";
      managedVolumes?: string[];
      name: string;
      spec: Record<string, unknown> & { volumes?: { Name: string }[] };
      labels?: Labels;
    }
  | { op: "remove"; kind: "volumes"; id: string }
  | { op: "remove" | "start" | "stop" | "restart"; kind: "containers" | "networks"; id: string; timeout?: number };

const owner = "org.testcontainers.libpod.owner";

export function resourceName(value: string): string {
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(value)) {
    throw new Error("Invalid Podman resource name");
  }
  return value;
}

export function resourceId(value: string): string {
  if (typeof value !== "string" || !/^[0-9a-f]{64}$/.test(value)) {
    throw new Error("Invalid Podman resource ID");
  }
  return value;
}

function matchesName({ kind, name }: Pick<Reservation, "kind" | "name">, info: Inspection): boolean {
  if (kind === "images") {
    const tags = info.RepoTags;
    return Array.isArray(tags) && tags.every((tag) => typeof tag === "string") && tags.includes(name);
  }
  return (kind === "networks" ? info.name : info.Name) === name;
}

function resourceLabels(kind: Reservation["kind"], info: Inspection): Labels | undefined {
  if (kind === "networks") {
    return info?.labels;
  }
  if (kind === "volumes") {
    return info?.Labels;
  }
  return info?.Config?.Labels ?? info?.labels ?? info?.Labels;
}

export class Ownership {
  private readonly session = randomUUID();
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
        : `${action.kind}/${"name" in action ? resourceName(action.name) : action.kind === "volumes" ? resourceName(action.id) : resourceId(action.id)}`;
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
    if (action.op === "allocate" || (action.op === "create" && action.kind === "networks")) {
      return withNames([`${action.kind}/${action.name}`], () => this.allocate(action));
    }
    if (action.op === "create") {
      const names = [...new Set((action.spec.volumes ?? []).map(({ Name }) => resourceName(Name)))];
      const locks = names.map((name) => `volumes/${name}`);
      for (const network of Object.keys(action.spec.Networks ?? {})) {
        locks.push(`networks/${resourceName(network)}`);
      }
      return withNames(locks.sort(), async () => {
        for (const name of names) {
          await this.checkVolume(name, action.managedVolumes?.includes(name));
        }
        return this.createContainer(action, locks.length > 0);
      });
    }
    const entry = [...this.reservations].find(({ kind, id }) => kind === action.kind && id === action.id);
    const locks = entry?.kind === "networks" || entry?.kind === "volumes" ? [`${entry.kind}/${entry.name}`] : [];
    return withNames(locks, async () => {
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
    });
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

  private async checkVolume(name: string, managed = false): Promise<void> {
    if (managed) {
      const volume = [...this.reservations].find((item) => item.kind === "volumes" && item.id === name);
      if (!volume || !(await this.verify(volume))) {
        throw new Error("Unowned Podman volume");
      }
      return;
    }
    const existing = await this.api.lookup<Inspection>(`volumes/${name}/json`);
    if (existing !== undefined && existing?.Name !== name) {
      throw new Error("Unexpected Podman volume name");
    }
  }

  private async occupied(action: Extract<Action, { op: "allocate" | "create" }>): Promise<boolean> {
    const existing = await this.api.lookup<Inspection>(`${action.kind}/${action.name}/json`);
    if (existing === undefined) {
      return false;
    }
    if (action.op !== "allocate" || !existing || !matchesName(action, existing)) {
      throw new Error("Podman resource already exists or cannot be verified");
    }
    return true;
  }

  private async allocate(action: Extract<Action, { op: "allocate" | "create" }>): Promise<string> {
    const { kind, name } = action;
    if (await this.occupied(action)) {
      return "";
    }
    const entry: Reservation = { kind, name, token: randomUUID() };
    const labels = { ...action.labels, [owner]: entry.token, [LABEL_TESTCONTAINERS_SESSION_ID]: this.session };
    const body =
      kind === "volumes"
        ? { Name: name, Labels: labels, IgnoreIfExists: false }
        : { name, driver: "bridge", dns_enabled: true, labels };
    this.reservations.add(entry);
    let receipt: Inspection;
    try {
      receipt = await this.api.json<Inspection>(`${kind}/create`, { method: "POST", body, resourceName: name });
    } catch (error) {
      if (error instanceof LibpodError && error.refusal === "exists") {
        this.reservations.delete(entry);
        if (action.op === "allocate") {
          return "";
        }
      }
      // Keep uncertain creates reserved for reconciliation by name on EOF.
      throw error;
    }
    const provisional = { ...entry };
    this.pin(provisional, receipt);
    return this.confirmCreate(entry, provisional);
  }

  private async confirmCreate(entry: Reservation, provisional: Reservation): Promise<string> {
    if (!provisional.id || !(await this.verify(provisional))) {
      throw new Error("Podman create ownership check failed");
    }
    Object.assign(entry, provisional);
    return provisional.id;
  }

  private async createContainer(
    { kind, name, spec, labels }: Extract<Action, { op: "create" }>,
    shared: boolean
  ): Promise<string> {
    const entry: Reservation = { kind, name, token: randomUUID() };
    const body = { ...spec, name, labels: { ...labels, [owner]: entry.token } };
    this.reservations.add(entry);
    const post = async () => {
      let text: string;
      try {
        text = await this.api.response(`${kind}/create`, { method: "POST", body });
      } catch (error) {
        if (error instanceof LibpodError && error.status === 409) {
          this.reservations.delete(entry);
        }
        throw error;
      }
      try {
        const id = resourceId(parseJson<Inspection>(text)?.Id ?? "");
        return await this.confirmCreate(entry, { ...entry, id });
      } catch (error) {
        if (shared) {
          throw new LostResponse((error as Error).message, { cause: error });
        }
        throw error;
      }
    };
    return shared ? this.mutate(entry, "create", post) : post();
  }

  private async verify(
    entry: Reservation,
    key = entry.kind === "images" ? entry.name : (entry.id ?? entry.name)
  ): Promise<Inspection | undefined> {
    const { kind } = entry;
    const info = await this.api.lookup<Inspection>(`${kind}/${key}/json`);
    if (info === undefined) {
      return undefined;
    }
    this.pin(entry, info);
    return info;
  }

  private pin(entry: Reservation, info: Inspection): void {
    const { kind, id, name, token } = entry;
    const shared = kind === "volumes" || kind === "networks";
    const labels = resourceLabels(kind, info);
    const actual = kind === "volumes" ? info?.Name : kind === "networks" ? info?.id : (info?.Id ?? info?.id);
    const created = kind === "networks" ? info?.created : info?.CreatedAt;
    if (
      !info ||
      !matchesName(entry, info) ||
      labels?.[owner] !== token ||
      (shared && labels[LABEL_TESTCONTAINERS_SESSION_ID] !== this.session) ||
      !actual ||
      (id && actual !== id) ||
      (shared && (typeof created !== "string" || !Number.isFinite(Date.parse(created)))) ||
      (entry.created && entry.created !== created)
    ) {
      throw new Error("Podman ownership mismatch");
    }
    const verifiedId = kind === "volumes" ? name : resourceId(actual);
    entry.id = verifiedId;
    entry.created = created;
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
          (error instanceof LibpodError && !error.refusal && (error.status === 408 || error.status >= 500))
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
        : this.api.json<Report | Report[]>(`${entry.kind}/${target}`, {
            method: "DELETE",
            resourceName: entry.kind === "networks" ? entry.name : undefined,
          });
    const reports = entry.kind !== "containers" ? await this.mutate(entry, "remove", request) : await request();
    if ([reports].flat().some((report) => report?.Err || report?.Error || report?.error || report?.Errors?.length)) {
      throw new Error("Podman failed to remove resource");
    }
    if (await this.verify(entry)) {
      throw new Error("Podman resource still present");
    }
    this.reservations.delete(entry);
  }

  private async reclaim(entry: Reservation): Promise<void> {
    const recoveringNetwork = entry.kind === "networks" && !entry.id;
    const candidate = recoveringNetwork ? { ...entry } : entry;
    const info = await this.verify(candidate);
    if (!info) {
      if (entry.id && entry.kind !== "volumes" && entry.kind !== "networks") {
        this.reservations.delete(entry);
      }
      return;
    }
    if (recoveringNetwork) {
      await this.confirmCreate(entry, candidate);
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
            kind !== "containers"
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
