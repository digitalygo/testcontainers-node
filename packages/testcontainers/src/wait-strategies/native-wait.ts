import { CompositeWaitStrategy } from "./composite-wait-strategy";
import { HealthCheckWaitStrategy } from "./health-check-wait-strategy";
import { HostPortWaitStrategy } from "./host-port-wait-strategy";
import { HttpWaitStrategy } from "./http-wait-strategy";
import { LogWaitStrategy } from "./log-wait-strategy";
import { OneShotStartupCheckStrategy } from "./one-shot-startup-startegy";
import { ShellWaitStrategy } from "./shell-wait-strategy";
import type { WaitStrategy } from "./wait-strategy";

export function acceptsNativeWait(strategy: WaitStrategy): boolean {
  if (strategy instanceof CompositeWaitStrategy) {
    return strategy.every(acceptsNativeWait);
  }
  return [
    HealthCheckWaitStrategy,
    HostPortWaitStrategy,
    HttpWaitStrategy,
    LogWaitStrategy,
    OneShotStartupCheckStrategy,
    ShellWaitStrategy,
  ].some((type) => strategy.constructor === type);
}
