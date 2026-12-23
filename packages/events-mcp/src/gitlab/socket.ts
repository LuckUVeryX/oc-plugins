import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as RcRef from "effect/RcRef";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import { Health, Rejected, Unavailable } from "../source/contract.ts";
import type { SourceError } from "../source/contract.ts";
import { GitlabAuth } from "./auth.ts";

const { forEach } = Effect;

export type Json = Schema.Json;

export interface ChannelIdentifier extends Schema.JsonObject {
  readonly channel: string;
}

export interface Interface {
  readonly subscribe: (
    identifier: ChannelIdentifier,
  ) => Effect.Effect<Stream.Stream<Json, SourceError>, SourceError, Scope.Scope>;
  readonly health: Stream.Stream<Health>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/gitlab/socket/Service",
) {}

interface GitlabSocketOptions {
  readonly url: string;
  readonly connect?: (url: string, headers: Readonly<Record<string, string>>) => WebSocket;

  readonly headers: Effect.Effect<Readonly<Record<string, string>>, SourceError>;
  readonly pingTimeout?: Duration.Input | undefined;
  readonly backoff?: Schedule.Schedule<unknown> | undefined;
}

const ControlFrame = Schema.Union([
  Schema.Struct({ type: Schema.tag("welcome") }),
  Schema.Struct({ type: Schema.tag("ping"), message: Schema.Json }),
  Schema.Struct({ type: Schema.tag("confirm_subscription"), identifier: Schema.String }),
  Schema.Struct({
    type: Schema.tag("reject_subscription"),
    identifier: Schema.optionalKey(Schema.String),
  }),
  Schema.Struct({
    type: Schema.tag("disconnect"),
    reconnect: Schema.Boolean,
    reason: Schema.optionalKey(Schema.String),
  }),
]);

const MessageFrame = Schema.Struct({
  identifier: Schema.String,
  message: Schema.Json,
});

const InboundFrame = Schema.Union([ControlFrame, MessageFrame]);

const decodeInbound = Schema.decodeUnknownEffect(Schema.fromJsonString(InboundFrame));

type SocketEvent = Data.TaggedEnum<{
  Message: { readonly data: string };
  Close: { readonly code: number };
  Error: { readonly message: string };
}>;

const eventsOfSocket = Data.taggedEnum<SocketEvent>();

const attach = (socket: WebSocket, events: Queue.Queue<SocketEvent>) => {
  socket.addEventListener("message", (event) => {
    Queue.offerUnsafe(events, eventsOfSocket.Message({ data: String(event.data) }));
  });
  socket.addEventListener("close", (event) => {
    Queue.offerUnsafe(events, eventsOfSocket.Close({ code: event.code }));
  });
  socket.addEventListener("error", () => {
    Queue.offerUnsafe(events, eventsOfSocket.Error({ message: "socket error" }));
  });
};

type ConnectionState = Data.TaggedEnum<{
  Closed: { readonly reason: string };
  Open: { readonly socket: WebSocket };
  Failed: { readonly error: SourceError };
}>;

const connectionState = Data.taggedEnum<ConnectionState>();

type SessionEnd = Data.TaggedEnum<{
  Disconnected: { readonly reason: string };
  Fatal: { readonly error: SourceError };
}>;

const sessionEnd = Data.taggedEnum<SessionEnd>();

type RetryDecision = "retry" | "reset" | "stop";

interface Entry {
  readonly messages: Queue.Queue<Json, SourceError>;
  readonly settled: Deferred.Deferred<true, SourceError>;
  confirmed: boolean;
}

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.JsonObject));

const sendFailed = () =>
  Unavailable.make({ message: "Could not send the watch request to GitLab. Arm a new watch" });

const send = Effect.fnUntraced(function* sendFrame(socket: WebSocket, frame: Schema.JsonObject) {
  const text = yield* encode(frame).pipe(Effect.mapError(sendFailed));

  if (socket.readyState !== WebSocket.OPEN) {
    return yield* sendFailed();
  }

  return yield* Effect.try({
    try: () => {
      socket.send(text);
    },
    catch: sendFailed,
  });
});

const frameDisconnect = (frame: {
  readonly reconnect: boolean;
  readonly reason?: string | undefined;
}): SessionEnd => {
  const reason = frame.reason ?? "disconnect";

  if (frame.reconnect) {
    return sessionEnd.Disconnected({ reason });
  }

  return sessionEnd.Fatal({
    error:
      reason === "unauthorized"
        ? Rejected.make({
            message:
              "GitLab rejected the token for this watch. Check GITLAB_TOKEN or the glab token for the host, then arm a new watch",
          })
        : Unavailable.make({ message: `GitLab closed this watch's connection: ${reason}` }),
  });
};

const defaultBackoff = Schedule.min([
  Schedule.exponential("500 millis").pipe(Schedule.jittered),
  Schedule.spaced("30 seconds"),
]);

export const makeGitlabSocket: (
  options: GitlabSocketOptions,
) => Effect.Effect<Interface, never, Scope.Scope> = Effect.fn("GitlabSocket.make")(
  function* makeGitlabSocket(
    options: GitlabSocketOptions,
  ): Effect.fn.Return<Interface, never, Scope.Scope> {
    const pingTimeout = options.pingTimeout ?? Duration.seconds(10);
    const backoff = options.backoff ?? defaultBackoff;

    const healthRef = yield* SubscriptionRef.make<Health>(
      Health.Degraded({ reason: "connecting" }),
    );

    const connection = yield* RcRef.make({
      acquire: Effect.gen(function* acquire() {
        const headers = yield* options.headers;

        let state: ConnectionState = connectionState.Closed({ reason: "connecting" });
        const feeds = new Map<string, Entry>();
        const mutex = yield* Semaphore.make(1);
        yield* SubscriptionRef.set(healthRef, Health.Degraded({ reason: state.reason }));

        const publishLive = Effect.gen(function* publishLive() {
          const health = yield* SubscriptionRef.get(healthRef);

          if (Predicate.isTagged(health, "Live")) {
            return;
          }

          for (const entry of feeds.values()) {
            if (!entry.confirmed) {
              return;
            }
          }

          yield* SubscriptionRef.set(healthRef, Health.Live());
        });

        const failEntries = (entries: Iterable<Entry>, error: SourceError) =>
          forEach(
            entries,
            (entry) =>
              Effect.all([Deferred.fail(entry.settled, error), Queue.fail(entry.messages, error)], {
                concurrency: 1,
                discard: true,
              }),
            { concurrency: 1, discard: true },
          );

        const reject = (identifier: string | undefined) =>
          mutex.withPermits(1)(
            Effect.gen(function* rejectFeed() {
              const targets: Entry[] = [];

              for (const [key, entry] of feeds) {
                if (identifier === undefined ? !entry.confirmed : key === identifier) {
                  targets.push(entry);
                }
              }

              yield* failEntries(
                targets,
                Rejected.make({
                  message:
                    "GitLab refused this watch. Check that the token can read the resource named in your watch arguments",
                }),
              );
            }),
          );

        const release = (identifier: string) =>
          mutex.withPermits(1)(
            Effect.gen(function* releaseChannel() {
              const entry = feeds.get(identifier);
              feeds.delete(identifier);

              if (entry !== undefined) {
                yield* Queue.shutdown(entry.messages);
              }

              if (Predicate.isTagged(state, "Open")) {
                yield* send(state.socket, { command: "unsubscribe", identifier }).pipe(
                  Effect.ignore,
                );

                if (feeds.size > 0) {
                  yield* publishLive;
                }
              }
            }),
          );

        const down = (end: SessionEnd): Effect.Effect<RetryDecision> =>
          mutex.withPermits(1)(
            Effect.gen(function* endSession() {
              if (Predicate.isTagged(end, "Fatal")) {
                state = connectionState.Failed({ error: end.error });
                yield* failEntries(feeds.values(), end.error);
                yield* SubscriptionRef.set(
                  healthRef,
                  Health.Degraded({ reason: end.error.message }),
                );

                return "stop" as const;
              }

              const opened = Predicate.isTagged(state, "Open");
              state = connectionState.Closed({ reason: end.reason });
              yield* SubscriptionRef.set(healthRef, Health.Degraded({ reason: state.reason }));

              return opened ? ("reset" as const) : ("retry" as const);
            }),
          );

        const openSession = (socket: WebSocket) =>
          mutex.withPermits(1)(
            Effect.gen(function* subscribeFeeds() {
              for (const [identifier, entry] of feeds) {
                entry.confirmed = false;
                yield* send(socket, { command: "subscribe", identifier });
              }

              state = connectionState.Open({ socket });
              yield* publishLive;
            }),
          );

        const lost = (reason: string) =>
          Predicate.isTagged(state, "Open")
            ? down(sessionEnd.Disconnected({ reason }))
            : Effect.succeed("retry" as const);

        const session = Effect.fn("GitlabSocket.session")(function* session(): Effect.fn.Return<
          RetryDecision,
          never,
          Scope.Scope
        > {
          const events = yield* Queue.unbounded<SocketEvent>();

          const socket = yield* Effect.acquireRelease(
            Effect.sync(
              () =>
                options.connect?.(options.url, headers) ??
                new WebSocket(options.url, { headers: { ...headers } }),
            ),
            (active) =>
              Effect.try({
                try: () => {
                  active.close(1000);
                },
                catch: (cause) =>
                  Unavailable.make({ message: "Could not close the GitLab socket", cause }),
              }).pipe(Effect.ignore),
          );

          attach(socket, events);

          while (true) {
            const next = yield* Queue.take(events).pipe(Effect.timeoutOption(pingTimeout));

            if (Option.isNone(next)) {
              return yield* lost("ping timeout");
            }

            const event = next.value;

            if (Predicate.isTagged(event, "Close")) {
              return yield* lost(`socket closed (${event.code})`);
            }

            if (Predicate.isTagged(event, "Error")) {
              return yield* lost(event.message);
            }

            const decoded = yield* decodeInbound(event.data).pipe(Effect.option);

            if (Option.isNone(decoded)) {
              continue;
            }

            const frame = decoded.value;

            if ("type" in frame && frame.type === "disconnect") {
              return yield* down(frameDisconnect(frame));
            }

            if (!Predicate.isTagged(state, "Open")) {
              if (
                "type" in frame &&
                frame.type === "welcome" &&
                !(yield* Effect.isSuccess(openSession(socket)))
              ) {
                return yield* down(sessionEnd.Disconnected({ reason: "subscribe send failed" }));
              }

              continue;
            }

            if (!("type" in frame)) {
              const entry = feeds.get(frame.identifier);

              if (entry !== undefined) {
                yield* Queue.offer(entry.messages, frame.message);
              }
            } else if (frame.type === "reject_subscription") {
              yield* reject(frame.identifier);
            } else if (frame.type === "confirm_subscription") {
              yield* mutex.withPermits(1)(
                Effect.gen(function* confirmSubscription() {
                  const entry = feeds.get(frame.identifier);

                  if (entry === undefined) {
                    return;
                  }

                  entry.confirmed = true;
                  yield* publishLive;
                  yield* Deferred.succeed(entry.settled, true);
                }),
              );
            }
          }
        });

        const driver = Effect.fn("GitlabSocket.driver")(function* driver() {
          const scheduleInput = undefined;
          let step = yield* Schedule.toStepWithSleep(backoff);

          while (true) {
            const decision = yield* Effect.scoped(session());

            if (decision === "stop") {
              return;
            }

            if (decision === "reset") {
              step = yield* Schedule.toStepWithSleep(backoff);
            }

            yield* step(scheduleInput);
          }
        });

        const acquireChannel = Effect.fn("GitlabSocket.acquireChannel")(function* acquireChannel(
          identifier: string,
        ) {
          const messages = yield* Queue.unbounded<Json, SourceError>();
          const settled = yield* Deferred.make<true, SourceError>();

          const register = mutex.withPermits(1)(
            Effect.suspend(() => {
              if (Predicate.isTagged(state, "Failed")) {
                return Effect.fail(state.error);
              }

              feeds.set(identifier, { messages, settled, confirmed: false });

              if (Predicate.isTagged(state, "Open")) {
                return send(state.socket, { command: "subscribe", identifier }).pipe(
                  Effect.tapError(() => Effect.sync(() => feeds.delete(identifier))),
                );
              }

              return Effect.void;
            }),
          );

          yield* Effect.acquireRelease(register, () => release(identifier));
          yield* Deferred.await(settled);

          return Stream.fromQueue(messages);
        });

        yield* driver().pipe(Effect.forkScoped);

        return acquireChannel;
      }),
    });

    const subscribe = Effect.fn("GitlabSocket.subscribe")(function* subscribe(
      identifier: ChannelIdentifier,
    ): Effect.fn.Return<Stream.Stream<Json, SourceError>, SourceError, Scope.Scope> {
      const acquireChannel = yield* RcRef.get(connection);

      const wire = yield* encode(identifier).pipe(Effect.mapError(sendFailed));

      return yield* acquireChannel(wire);
    });

    return {
      subscribe,
      health: SubscriptionRef.changes(healthRef),
    };
  },
);

export const layer = Layer.effect(
  Service,
  Effect.gen(function* layer() {
    const identity = yield* GitlabAuth.Service;

    return yield* makeGitlabSocket({
      url: `wss://${identity.host}/-/cable`,
      headers: identity.identity.pipe(
        Effect.map((value) => ({
          Authorization: `Bearer ${Redacted.value(value.token)}`,
          Origin: `https://${identity.host}`,
        })),
      ),
    });
  }),
);
