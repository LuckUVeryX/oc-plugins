import {
  Context,
  Effect,
  Layer,
  Option,
  PubSub,
  RcRef,
  Schema,
  type Scope,
  type Stream,
} from "effect";
import { io } from "socket.io-client";
import { Health, Rejected, type SourceError } from "../source/contract.ts";
import { makeSubscription } from "../source/subscription.ts";
import { token } from "./client.ts";

// Most updates patch a step and carry no status.
const BuildUpdate = Schema.Struct({
  buildId: Schema.String,
  context: Schema.Struct({ appId: Schema.String }),
  payload: Schema.Struct({ status: Schema.optionalKey(Schema.String) }),
});
const decodeUpdate = Schema.decodeUnknownOption(BuildUpdate);

export interface StatusChange {
  readonly buildId: string;
  readonly appId: string;
  readonly status: string;
}

export interface Session {
  readonly updates: Stream.Stream<StatusChange, SourceError>;
  /** Emits Live once per connection. */
  readonly health: Stream.Stream<Health>;
}

export interface Interface {
  readonly subscribe: Effect.Effect<Session, SourceError, Scope.Scope>;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/CodemagicSocket") {}

const rejected = new Rejected({
  message: "Codemagic refused the connection. Check CODEMAGIC_TOKEN, then arm a new watch.",
});

export const makeSocket = (options: {
  readonly url: string;
  readonly token: Effect.Effect<string, SourceError>;
}): Effect.Effect<Interface, never, Scope.Scope> =>
  Effect.gen(function* () {
    const connection = yield* RcRef.make({
      acquire: Effect.gen(function* () {
        const token = yield* options.token;
        const { run, setHealth, ready, settle, fail, subscribe } = yield* makeSubscription(
          Health.Degraded({ reason: "connecting" }),
        );
        const updates = yield* PubSub.unbounded<StatusChange>();
        const socket = yield* Effect.acquireRelease(
          Effect.sync(() =>
            io(options.url, {
              forceNew: true,
              transports: ["websocket"],
              extraHeaders: { "x-auth-token": token },
            }),
          ),
          (socket) => Effect.sync(() => socket.disconnect()),
        );
        socket.on("connect", () => {
          setHealth(Health.Live());
          settle();
        });
        socket.on("disconnect", (reason) => {
          setHealth(Health.Degraded({ reason: `Codemagic connection closed: ${reason}` }));
          // socket.io-client reconnects on its own except after the server closes the connection.
          if (reason === "io server disconnect")
            run(
              Effect.delay(
                Effect.sync(() => socket.connect()),
                "1 second",
              ),
            );
        });
        socket.on("connect_error", (error) => {
          setHealth(Health.Degraded({ reason: `Codemagic connection failed: ${error.message}` }));
          // An inactive socket was refused by the server and will not retry.
          if (socket.active) return settle();
          fail(rejected);
        });
        socket.on("BUILD_UPDATE", (message: unknown) => {
          const update = decodeUpdate(message);
          if (Option.isNone(update)) {
            run(Effect.logWarning("Ignoring a malformed Codemagic BUILD_UPDATE"));
            return;
          }
          const { buildId, context, payload } = update.value;
          if (payload.status === undefined) return;
          PubSub.publishUnsafe(updates, { buildId, appId: context.appId, status: payload.status });
        });
        yield* ready;
        return { subscribe, updates };
      }),
    });
    return {
      subscribe: Effect.gen(function* () {
        const { subscribe, updates } = yield* RcRef.get(connection);
        const { events, health } = yield* subscribe(updates);
        return { updates: events, health };
      }),
    };
  });

export const layer = Layer.effect(
  Service,
  makeSocket({ url: "wss://ws2.codemagic.io", token }).pipe(Effect.map(Service.of)),
);

export * as CodemagicSocket from "./socket.ts";
