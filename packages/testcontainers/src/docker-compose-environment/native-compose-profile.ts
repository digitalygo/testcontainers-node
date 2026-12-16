import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { isIP } from "node:net";
import { isAbsolute, resolve } from "node:path";
import { isAlias, isNode, isScalar, parseDocument, visit } from "yaml";
import { ImageName } from "../container-runtime/image-name";

export type NativeComposeProfile = { services: NativeComposeService[] };
export type NativeComposeService = {
  name: string;
  readonly image: ImageName;
  command?: string[];
  environment: Record<string, string>;
  ports: number[];
  aliases: string[];
  mounts: Array<{ volume: string; target: string; readOnly: boolean }>;
};

const MAX_BYTES = 64 * 1024;
const DNS_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;

export async function readNativeComposeProfile(
  filePath: string,
  files: string | string[],
  services?: string[]
): Promise<NativeComposeProfile> {
  const source = await readFile(filePath, files);
  const root = mapping(parseYaml(source), "document", ["services", "networks", "volumes"]);
  if (root.has("networks")) {
    mapping(defaultNetwork(root.get("networks")), "default network", []);
  }
  const volumes = mapping(root.get("volumes"), "volumes");
  for (const [name, volume] of volumes) {
    check(/^[a-z0-9][a-z0-9_.-]{0,62}$/.test(name), "volume name");
    mapping(volume, "volume declaration", []);
  }
  const definitions = mapping(root.get("services"), "services");
  check(definitions.size > 0 && definitions.size <= 32, "services");
  const names = new Set(definitions.keys());
  const parsed = Array.from(definitions, ([name, definition]) => parseService(name, definition, volumes, names));
  if (services === undefined) {
    return { services: parsed };
  }
  check(Array.isArray(services) && services.length > 0 && services.length <= definitions.size, "service selection");
  const selected = parsed.filter(({ name }) => services.includes(name));
  check(selected.length === services.length, "service selection");
  return { services: selected };
}

function check(valid: unknown, field: string): asserts valid {
  if (!valid) {
    throw new Error(`Invalid or unsupported native Compose ${field}`);
  }
}

async function readFile(filePath: string, files: string | string[]): Promise<string> {
  const file = Array.isArray(files) ? files[0] : files;
  check(!Array.isArray(files) || files.length === 1, "file count");
  check(typeof file === "string" && /\.ya?ml$/.test(file) && !isAbsolute(file) && !file.includes(":"), "file name");
  check(!file.split(/[\\/]/).includes("..") && !/\p{Cc}/u.test(file), "file path");
  // Resolve the caller's base once, but do not follow links below it.
  const path = resolve(await realpath(filePath), file);
  const before = await lstat(path);
  check((await realpath(path)) === path, "file path");
  check(before.isFile() && before.size <= MAX_BYTES, "file type or size");
  const handle = await open(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const stat = await handle.stat();
    check(stat.isFile() && stat.dev === before.dev && stat.ino === before.ino, "file identity");
    const bytes = Buffer.alloc(MAX_BYTES + 1);
    let length = 0;
    while (length < bytes.length) {
      const { bytesRead } = await handle.read(bytes, length, bytes.length - length);
      if (!bytesRead) {
        break;
      }
      length += bytesRead;
    }
    check(length <= MAX_BYTES, "file size");
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, length));
  } finally {
    await handle.close();
  }
}

function parseYaml(source: string): unknown {
  check(!/^%/m.test(source) && !/[\p{Cc}\uFEFF]/u.test(source.replace(/\r?\n/g, "")), "YAML source");
  const doc = parseDocument(source, { prettyErrors: false, resolveKnownTags: false, merge: false });
  check(!doc.errors.length && !doc.warnings.length, "YAML document");
  let nodes = 0;
  visit(doc, (key, node, path) => {
    check(++nodes <= 2048 && path.length <= 16, "YAML complexity");
    check(!isAlias(node) && !(isNode(node) && (node.tag || node.anchor)), "YAML metadata");
    if (key === "key") {
      check(isScalar(node) && typeof node.value === "string" && node.value !== "<<" && node.value.length <= 128, "key");
    }
    if (isScalar(node)) {
      if (typeof node.value === "number") {
        check(/^[1-9]\d{0,4}$/.test(node.source ?? ""), "number");
      } else {
        check(
          typeof node.value === "string" && node.value.length <= 4096 && !/[$\p{Cc}\p{Cs}]/u.test(node.value),
          "literal"
        );
      }
    }
  });
  return doc.toJS({ mapAsMap: true, maxAliasCount: 0 });
}

function mapping(value: unknown = new Map(), field: string, keys?: string[]): Map<string, unknown> {
  check(value instanceof Map && value.size <= 128, field);
  if (keys) {
    for (const key of value.keys()) {
      check(keys.includes(key), `${field} key`);
    }
  }
  return value;
}

function list(value: unknown, field: string): unknown[] {
  check(Array.isArray(value) && value.length > 0 && value.length <= 128, field);
  return value;
}

function literal(value: unknown): string {
  check(typeof value === "string", "string");
  return value;
}

function defaultNetwork(value: unknown): unknown {
  const networks = mapping(value, "networks", ["default"]);
  check(networks.has("default"), "default network");
  return networks.get("default");
}

function parseService(
  name: string,
  value: unknown,
  volumes: Map<string, unknown>,
  names: Set<string>
): NativeComposeService {
  check(DNS_LABEL.test(name), "service name");
  const service = mapping(value, "service", ["image", "command", "environment", "ports", "networks", "volumes"]);
  const image = parseImage(literal(service.get("image")));
  const command = service.has("command") ? list(service.get("command"), "command").map(literal) : undefined;
  check(!command || command[0].trim(), "command");
  const environment = Object.fromEntries(
    Array.from(mapping(service.get("environment"), "environment"), ([key, val]) => {
      check(/^[A-Za-z_][A-Za-z0-9_]*$/.test(key), "environment key");
      return [key, literal(val)];
    })
  );
  const ports = service.has("ports") ? list(service.get("ports"), "ports").map(parsePort) : [];
  check(new Set(ports).size === ports.length, "duplicate port");
  const aliases: string[] = [];
  if (service.has("networks")) {
    const network = mapping(defaultNetwork(service.get("networks")), "service network", ["aliases"]);
    for (const entry of list(network.get("aliases"), "aliases")) {
      const alias = literal(entry);
      check(alias.length <= 253 && !isIP(alias) && alias.split(".").every((label) => DNS_LABEL.test(label)), "alias");
      check(!names.has(alias), "duplicate alias");
      names.add(alias);
      aliases.push(alias);
    }
  }
  const mounts = service.has("volumes")
    ? list(service.get("volumes"), "mounts").map((entry) => parseMount(literal(entry), volumes))
    : [];
  check(new Set(mounts.map(({ target }) => target)).size === mounts.length, "duplicate mount target");
  return { name, image, command, environment, ports, aliases, mounts };
}

function parseMount(entry: string, volumes: Map<string, unknown>) {
  const [volume, target, mode = "rw", extra] = entry.split(":");
  check(volumes.has(volume) && extra === undefined && (mode === "ro" || mode === "rw"), "mount");
  check(target?.startsWith("/") && target.length <= 1024, "mount target");
  for (const part of target.slice(1).split("/")) {
    check(/^[A-Za-z0-9_.-]{1,255}$/.test(part) && part !== "." && part !== "..", "mount target");
  }
  return { volume, target, readOnly: mode === "ro" };
}

function parseImage(image: string): ImageName {
  check(image.length <= 512, "image length");
  const [reference, digest, extra] = image.split("@");
  check(extra === undefined && (digest === undefined || /^sha256:[a-f0-9]{64}$/.test(digest)), "image digest");
  const parts = reference.split("/");
  const [last, tag, tail] = parts[parts.length - 1].split(":");
  parts[parts.length - 1] = last;
  check(tail === undefined && (tag === undefined ? digest : /^\w[\w.-]{0,127}$/.test(tag)), "image tag");
  check(parts.join("/").length <= 255, "image name length");
  if (parts.length > 1 && /[.:]/.test(parts[0])) {
    const [host, port, rest] = parts[0].split(":");
    parts.shift();
    check(rest === undefined && host.split(".").every((part) => DNS_LABEL.test(part)), "image registry");
    check(port === undefined || (/^[1-9]\d{0,4}$/.test(port) && Number(port) <= 65535), "registry port");
  }
  check(
    parts.every((part) => /^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*$/.test(part)),
    "image name"
  );
  const parsed = ImageName.fromString(image);
  check(parsed.tag === (tag ?? digest) && parsed.digest === digest, "image reference");
  check(digest === undefined || parsed.string.endsWith(`@${digest}`), "image digest");
  return parsed;
}

function parsePort(value: unknown): number {
  const port = mapping(value, "port", ["target", "host_ip", "protocol"]);
  const target = port.get("target");
  check(typeof target === "number" && Number.isInteger(target) && target >= 1 && target <= 65535, "port target");
  check(
    port.get("host_ip") === "127.0.0.1" && (!port.has("protocol") || port.get("protocol") === "tcp"),
    "port binding"
  );
  return target;
}
