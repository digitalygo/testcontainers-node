import type { GenericContainer } from "./generic-container/generic-container";
import type { TestContainer } from "./test-container";

type BuilderMethodName<T> = Extract<keyof T, `with${string}`>;

describe("TestContainer", () => {
  it("keeps only withVolumeMount off the interface for existing implementers", () => {
    type GenericOnly = Exclude<BuilderMethodName<GenericContainer>, keyof TestContainer>;
    expectTypeOf<GenericOnly>().toEqualTypeOf<"withVolumeMount">();
  });
});
