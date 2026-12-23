import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as RcRef from "effect/RcRef";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import type * as Stream from "effect/Stream";
import { io } from "socket.io-client";

import { Health, Rejected } from "../source/contract.ts";
import type { SourceError } from "../source/contract.ts";
import * as Subscription from "../source/subscription.ts";

export const Id = Schema.String.check(Schema.isPattern(/^[\da-zA-Z_-]+$/u));

const Change = Schema.Struct({
  buildId: Id,
  appId: Id,
  status: Schema.NonEmptyString,
});

export type StatusChange = typeof Change.Type;

const BuildUpdate = Schema.Struct({
  buildId: Id,
  context: Schema.Struct({ appId: Id }),
  payload: Schema.Struct({ status: Schema.optionalKey(Change.fields.status) }),
});

const decodeUpdate = Schema.decodeUnknownOption(BuildUpdate);

export interface Session {
  readonly updates: Stream.Stream<StatusChange, SourceError>;

  readonly health: Stream.Stream<Health>;
}

export interface Interface {
  readonly subscribe: Effect.Effect<Session, SourceError, Scope.Scope>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/codemagic/socket/Service",
) {}

const rejected = Rejected.make({
  message: "Codemagic refused the connection. Check CODEMAGIC_TOKEN, then arm a new watch.",
});

export const makeSocket = (options: {
  readonly url: string;
  readonly token: string;
}): Effect.Effect<Interface, never, Scope.Scope> =>
  Effect.gen(function* openSocket() {
    const connection = yield* RcRef.make({
      acquire: Effect.gen(function* acquire() {
        const { run, setHealth, ready, settle, fail, subscribe } =
          yield* Subscription.makeSubscription(Health.Degraded({ reason: "connecting" }));

        const updates = yield* PubSub.unbounded<StatusChange>();

        const socket = yield* Effect.acquireRelease(
          Effect.sync(() =>
            io(options.url, {
              forceNew: true,
              transports: ["websocket"],
              extraHeaders: { "x-auth-token": options.token },
            }),
          ),
          (connectionSocket) => Effect.sync(() => connectionSocket.disconnect()),
        );

        socket.on("connect", () => {
          setHealth(Health.Live());
          settle();
        });
        socket.on("disconnect", (reason) => {
          setHealth(Health.Degraded({ reason: `Codemagic connection closed: ${reason}` }));

          if (reason === "io server disconnect") {
            run(
              Effect.delay(
                Effect.sync(() => socket.connect()),
                "1 second",
              ),
            );
          }
        });
        socket.on("connect_error", (error) => {
          setHealth(Health.Degraded({ reason: `Codemagic connection failed: ${error.message}` }));

          if (socket.active) {
            settle();
          } else {
            fail(rejected);
          }
        });
        socket.on("BUILD_UPDATE", (message) => {
          const update = decodeUpdate(message);

          if (Option.isNone(update)) {
            run(Effect.logWarning("Ignoring a malformed Codemagic BUILD_UPDATE"));

            return;
          }

          const { buildId, context, payload } = update.value;

          if (payload.status === undefined) {
            return;
          }

          PubSub.publishUnsafe(updates, { buildId, appId: context.appId, status: payload.status });
        });
        yield* ready;

        return { subscribe, updates };
      }),
    });

    return {
      subscribe: Effect.gen(function* subscribeToUpdates() {
        const { subscribe, updates } = yield* RcRef.get(connection);
        const { events, health } = yield* subscribe(updates);

        return { updates: events, health };
      }),
    };
  });

export const layer = (token: string) =>
  Layer.effect(
    Service,
    makeSocket({ url: "wss://ws2.codemagic.io", token }).pipe(Effect.map(Service.of)),
  );

export const CodemagicSocket = { Service, layer };
