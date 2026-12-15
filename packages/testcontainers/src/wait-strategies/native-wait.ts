import { isProxy } from "node:util/types";
import { unsupported } from "../container-runtime/libpod/transport";
import { CompositeWaitStrategy } from "./composite-wait-strategy";
import { HealthCheckWaitStrategy } from "./health-check-wait-strategy";
import { HostPortWaitStrategy } from "./host-port-wait-strategy";
import { HttpWaitStrategy } from "./http-wait-strategy";
import { LogWaitStrategy } from "./log-wait-strategy";
import { OneShotStartupCheckStrategy } from "./one-shot-startup-startegy";
import { ShellWaitStrategy } from "./shell-wait-strategy";
import { drain } from "./utils/drain";
import { AbstractWaitStrategy, type WaitStrategy } from "./wait-strategy";

const leaves = [
  HealthCheckWaitStrategy,
  HostPortWaitStrategy,
  HttpWaitStrategy,
  LogWaitStrategy,
  OneShotStartupCheckStrategy,
  ShellWaitStrategy,
];

export function acceptsNativeWait(strategy: WaitStrategy): boolean {
  if (strategy instanceof CompositeWaitStrategy) {
    return strategy.every(acceptsNativeWait);
  }
  return leaves.some((type) => strategy.constructor === type);
}

type Branch = { wait: WaitStrategy; limit: number };

class NativeReadinessWait extends AbstractWaitStrategy {
  constructor(
    private readonly branches: Branch[],
    private readonly deadline: number
  ) {
    super();
  }

  public async waitUntilReady(...args: Parameters<WaitStrategy["waitUntilReady"]>): Promise<void> {
    const start = Date.now();
    const remaining = Math.min(this.deadline - start, this.isStartupTimeoutSet() ? this.getStartupTimeout() : Infinity);
    if (!(remaining > 0) || this.branches.some(({ limit }) => !(limit > 0))) {
      throw new Error("Startup timeout exhausted before readiness check");
    }
    await drain(
      this.branches.map(async ({ wait, limit }) => {
        const timeout = Math.min(remaining, limit);
        if (Number.isFinite(timeout)) {
          wait.withStartupTimeout(timeout);
        }
        await wait.waitUntilReady(...args);
        if (Date.now() - start > timeout) {
          throw new Error(`Readiness check exceeded ${timeout}ms`);
        }
      })
    );
  }
}

// Snapshot the entire selection before any branch receives the owned handle.
export function nativeWait(
  strategy: WaitStrategy,
  deadline = Infinity,
  validateLimit?: (limit: number) => void
): WaitStrategy {
  const branches: Branch[] = [];
  snapshot(strategy, Infinity, new Set(), branches, validateLimit);
  return new NativeReadinessWait(branches, deadline);
}

function validatedFields(strategy: WaitStrategy, ancestors: Set<WaitStrategy>) {
  if (!strategy || isProxy(strategy) || ancestors.has(strategy)) {
    return unsupported("Custom Dockerode waits");
  }
  const prototype = Object.getPrototypeOf(strategy);
  if (prototype !== CompositeWaitStrategy.prototype && !leaves.some((type) => prototype === type.prototype)) {
    return unsupported("Custom Dockerode waits");
  }
  const fields = Object.getOwnPropertyDescriptors(strategy);
  for (const [key, field] of Object.entries(fields)) {
    if (key in prototype || !("value" in field)) {
      return unsupported("Custom Dockerode waits");
    }
  }
  return { prototype, fields };
}

function snapshot(
  strategy: WaitStrategy,
  limit: number,
  ancestors: Set<WaitStrategy>,
  branches: Branch[],
  validateLimit?: (limit: number) => void
): void {
  const { prototype, fields } = validatedFields(strategy, ancestors);
  if (prototype !== CompositeWaitStrategy.prototype) {
    const wait: WaitStrategy = Object.create(prototype, fields);
    if (wait.isStartupTimeoutSet()) {
      const timeout = wait.getStartupTimeout();
      validateLimit?.(timeout);
      limit = Math.min(limit, timeout);
    }
    branches.push({ wait: wait instanceof HostPortWaitStrategy ? new HostPortWaitStrategy(true) : wait, limit });
    return;
  }
  const children = fields.waitStrategies?.value;
  if (!Array.isArray(children) || isProxy(children)) {
    unsupported("Custom Dockerode waits");
  }
  const deadline = fields.deadline?.value;
  if (deadline !== undefined) {
    validateLimit?.(deadline);
  }
  const childLimit = Math.min(limit, deadline ?? Infinity);
  ancestors.add(strategy);
  for (let index = 0; index < children.length; index++) {
    const child = Object.getOwnPropertyDescriptor(children, index);
    if (!child || !("value" in child)) {
      unsupported("Custom Dockerode waits");
    }
    snapshot(child.value, childLimit, ancestors, branches, validateLimit);
  }
  ancestors.delete(strategy);
}
