import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";

import type { EventType, Source } from "./contract.ts";

export interface Interface {
  readonly sources: readonly Source[];

  readonly events: readonly EventType[];
  readonly get: (name: string) => EventType | undefined;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/source/registry/Service",
) {}

export const layer = <R>(
  sources: Effect.Effect<readonly Source[], never, R>,
): Layer.Layer<Service, never, Exclude<R, Scope.Scope>> =>
  Layer.effect(
    Service,
    Effect.gen(function* buildRegistry() {
      const built = yield* sources;
      const byName = new Map<string, EventType>();

      for (const source of built) {
        for (const event of source.events) {
          const name = `${source.name}.${event.name}`;

          if (byName.has(name)) {
            return yield* Effect.die(new Error(`Duplicate event names: ${name}`));
          }

          byName.set(name, { ...event, name });
        }
      }

      return Service.of({
        sources: built,
        events: [...byName.values()],
        get: (name) => byName.get(name),
      });
    }),
  );

export const Registry = { Service, layer };
