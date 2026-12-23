import * as Cache from "effect/Cache";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RcMap from "effect/RcMap";
import * as Ref from "effect/Ref";
import type * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import type { EventType, Event, SourceError, Feed } from "../source/contract.ts";

export interface FeedKey {
  readonly eventType: EventType;
  readonly params: Schema.JsonObject;
}

export interface Interface {
  readonly acquire: (key: FeedKey) => Effect.Effect<Feed, SourceError, Scope.Scope>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/watch/feeds/Service",
) {}

export const layer = Layer.effect(
  Service,
  Effect.gen(function* layer() {
    const feeds = yield* RcMap.make({
      lookup: Effect.fnUntraced(function* lookup(key: FeedKey) {
        const claims = yield* Cache.make<string, Ref.Ref<boolean>>({
          capacity: 10_000,
          timeToLive: "1 hour",
          lookup: () => Ref.make(false),
        });

        const admit = Effect.fnUntraced(function* admit(event: Event) {
          if (event.id === undefined) {
            return true;
          }

          const claim = yield* Cache.get(claims, event.id);

          return !(yield* Ref.getAndSet(claim, true));
        });

        const feed = yield* key.eventType.subscribe(key.params);

        const events = yield* feed.events.pipe(
          Stream.filterEffect(admit),
          Stream.share({ capacity: "unbounded" }),
        );

        return { events, health: feed.health };
      }),
      idleTimeToLive: 0,
    });

    const acquire = Effect.fn("Feeds.acquire")(function* acquire(key: FeedKey) {
      return yield* RcMap.get(feeds, key);
    });

    return Service.of({ acquire });
  }),
);

export const Feeds = { Service, layer };
