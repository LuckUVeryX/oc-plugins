import {
  Context,
  Deferred,
  Duration,
  Effect,
  Layer,
  Option,
  Queue,
  RcRef,
  Redacted,
  Schedule,
  Schema,
  Scope,
  Semaphore,
  Stream,
  SubscriptionRef,
} from "effect";
import { Health, Rejected, type SourceError, Unavailable } from "../source/contract.ts";
import { GitlabAuth } from "./auth.ts";

export type Json = Schema.Json;

/** Action Cable identifies a subscription by a JSON object that names its channel. */
export interface ChannelIdentifier extends Schema.JsonObject {
  readonly channel: string;
}

export interface Interface {
  readonly subscribe: (
    identifier: ChannelIdentifier,
  ) => Effect.Effect<Stream.Stream<Json, SourceError>, SourceError, Scope.Scope>;
  readonly health: Stream.Stream<Health>;
}

export class Service extends Context.Service<Service, Interface>()("@events-mcp/GitlabSocket") {}

interface GitlabSocketOptions {
  readonly url: string;
  /** Resolved when the connection is acquired, so a token failure fails that subscribe. */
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

type SocketEvent =
  | { readonly _tag: "Message"; readonly data: string }
  | { readonly _tag: "Close"; readonly code: number; readonly reason: string }
  | { readonly _tag: "Error"; readonly message: string };

const closeQuietly = (socket: WebSocket) => {
  try {
    socket.close(1000);
  } catch {}
};

const attach = (socket: WebSocket, events: Queue.Queue<SocketEvent>) => {
  socket.addEventListener("message", (event) => {
    Queue.offerUnsafe(events, { _tag: "Message", data: String(event.data) });
  });
  socket.addEventListener("close", (event) => {
    Queue.offerUnsafe(events, { _tag: "Close", code: event.code, reason: event.reason });
  });
  socket.addEventListener("error", () => {
    Queue.offerUnsafe(events, { _tag: "Error", message: "socket error" });
  });
};

type ConnectionState =
  | { readonly _tag: "Closed" }
  | { readonly _tag: "Open"; readonly socket: WebSocket }
  | { readonly _tag: "Failed"; readonly error: SourceError };

type SessionEnd =
  | { readonly _tag: "Disconnected"; readonly reason: string }
  | { readonly _tag: "Fatal"; readonly error: SourceError };

type RetryDecision = "retry" | "reset" | "stop";

interface Entry {
  readonly messages: Queue.Queue<Json, SourceError>;
  readonly settled: Deferred.Deferred<void, SourceError>;
  confirmed: boolean;
}

const send = (socket: WebSocket, frame: unknown) =>
  Effect.try({
    try: () => socket.send(JSON.stringify(frame)),
    catch: () =>
      new Unavailable({
        message: "Could not send the watch request to GitLab. Arm a new watch",
      }),
  });

const frameDisconnect = (frame: {
  readonly reconnect: boolean;
  readonly reason?: string | undefined;
}): SessionEnd => {
  const reason = frame.reason ?? "disconnect";
  if (frame.reconnect) return { _tag: "Disconnected", reason };
  return {
    _tag: "Fatal",
    error:
      reason === "unauthorized"
        ? new Rejected({
            message:
              "GitLab rejected the token for this watch. Check GITLAB_TOKEN or the glab token for the host, then arm a new watch",
          })
        : new Unavailable({ message: `GitLab closed this watch's connection: ${reason}` }),
  };
};

const defaultBackoff = Schedule.min([
  Schedule.exponential("500 millis").pipe(Schedule.jittered),
  Schedule.spaced("30 seconds"),
]);

export const makeGitlabSocket: (
  options: GitlabSocketOptions,
) => Effect.Effect<Interface, never, Scope.Scope> = Effect.fn("GitlabSocket.make")(function* (
  options: GitlabSocketOptions,
): Effect.fn.Return<Interface, never, Scope.Scope> {
  const pingTimeout = options.pingTimeout ?? Duration.seconds(10);
  const backoff = options.backoff ?? defaultBackoff;
  const healthRef = yield* SubscriptionRef.make<Health>(Health.Degraded({ reason: "connecting" }));

  const connection = yield* RcRef.make({
    acquire: Effect.gen(function* () {
      const headers = yield* options.headers;
      // The session fiber owns state transitions. Serialize them with channel acquisition and release.
      let state: ConnectionState = { _tag: "Closed" };
      const feeds = new Map<string, Entry>();
      const mutex = yield* Semaphore.make(1);
      yield* SubscriptionRef.set(healthRef, Health.Degraded({ reason: "connecting" }));

      const publishLive = Effect.gen(function* () {
        if ((yield* SubscriptionRef.get(healthRef))._tag === "Live") return;
        for (const entry of feeds.values()) if (!entry.confirmed) return;
        yield* SubscriptionRef.set(healthRef, Health.Live());
      });

      const failEntries = (entries: Iterable<Entry>, error: SourceError) =>
        Effect.forEach(
          entries,
          (entry) =>
            Effect.all([Deferred.fail(entry.settled, error), Queue.fail(entry.messages, error)], {
              discard: true,
            }),
          { discard: true },
        );

      const reject = (identifier: string | undefined) =>
        mutex.withPermits(1)(
          Effect.gen(function* () {
            const targets: Array<Entry> = [];
            for (const [key, entry] of feeds) {
              if (identifier === undefined ? !entry.confirmed : key === identifier)
                targets.push(entry);
            }
            yield* failEntries(
              targets,
              new Rejected({
                message:
                  "GitLab refused this watch. Check that the token can read the resource named in your watch arguments",
              }),
            );
          }),
        );

      const release = (identifier: string) =>
        mutex.withPermits(1)(
          Effect.gen(function* () {
            const entry = feeds.get(identifier);
            feeds.delete(identifier);
            if (entry) yield* Queue.shutdown(entry.messages);
            if (state._tag === "Open") {
              yield* send(state.socket, { command: "unsubscribe", identifier }).pipe(Effect.ignore);
              if (feeds.size > 0) yield* publishLive;
            }
          }),
        );

      const down = (end: SessionEnd): Effect.Effect<RetryDecision> =>
        mutex.withPermits(1)(
          Effect.gen(function* () {
            if (end._tag === "Fatal") {
              state = { _tag: "Failed", error: end.error };
              yield* failEntries(feeds.values(), end.error);
              yield* SubscriptionRef.set(healthRef, Health.Degraded({ reason: end.error.message }));
              return "stop" as const;
            }
            const opened = state._tag === "Open";
            state = { _tag: "Closed" };
            yield* SubscriptionRef.set(healthRef, Health.Degraded({ reason: end.reason }));
            return opened ? ("reset" as const) : ("retry" as const);
          }),
        );

      const openSession = (socket: WebSocket) =>
        mutex.withPermits(1)(
          Effect.gen(function* () {
            for (const [identifier, entry] of feeds) {
              entry.confirmed = false;
              yield* send(socket, { command: "subscribe", identifier });
            }
            state = { _tag: "Open", socket };
            yield* publishLive;
          }),
        );

      const session = Effect.fn("GitlabSocket.session")(function* (): Effect.fn.Return<
        RetryDecision,
        never,
        Scope.Scope
      > {
        const events = yield* Queue.unbounded<SocketEvent>();
        const socket = yield* Effect.acquireRelease(
          Effect.sync(() => new WebSocket(options.url, { headers: { ...headers } })),
          (socket) => Effect.sync(() => closeQuietly(socket)),
        );
        attach(socket, events);

        const lost = (reason: string) =>
          state._tag === "Open"
            ? down({ _tag: "Disconnected", reason })
            : Effect.succeed("retry" as const);

        while (true) {
          const next = yield* Queue.take(events).pipe(Effect.timeoutOption(pingTimeout));
          if (Option.isNone(next)) return yield* lost("ping timeout");
          const event = next.value;
          if (event._tag === "Close") return yield* lost(`socket closed (${event.code})`);
          if (event._tag === "Error") return yield* lost(event.message);
          const decoded = yield* decodeInbound(event.data).pipe(Effect.option);
          if (Option.isNone(decoded)) continue;
          const frame = decoded.value;
          // GitLab can refuse the token before welcome.
          if ("type" in frame && frame.type === "disconnect")
            return yield* down(frameDisconnect(frame));
          if (state._tag !== "Open") {
            if (
              "type" in frame &&
              frame.type === "welcome" &&
              !(yield* Effect.isSuccess(openSession(socket)))
            )
              return yield* down({ _tag: "Disconnected", reason: "subscribe send failed" });
            continue;
          }
          if (!("type" in frame)) {
            const entry = feeds.get(frame.identifier);
            if (entry) yield* Queue.offer(entry.messages, frame.message);
          } else if (frame.type === "reject_subscription") {
            yield* reject(frame.identifier);
          } else if (frame.type === "confirm_subscription") {
            yield* mutex.withPermits(1)(
              Effect.gen(function* () {
                const entry = feeds.get(frame.identifier);
                if (!entry) return;
                entry.confirmed = true;
                yield* publishLive;
                yield* Deferred.succeed(entry.settled, undefined);
              }),
            );
          }
        }
      });

      const driver = Effect.fn("GitlabSocket.driver")(function* () {
        let step = yield* Schedule.toStepWithSleep(backoff);
        while (true) {
          const decision = yield* Effect.scoped(session());
          if (decision === "stop") return;
          if (decision === "reset") step = yield* Schedule.toStepWithSleep(backoff);
          yield* step(undefined);
        }
      });

      const acquireChannel = Effect.fn("GitlabSocket.acquireChannel")(function* (
        identifier: string,
      ) {
        const messages = yield* Queue.unbounded<Json, SourceError>();
        const settled = yield* Deferred.make<void, SourceError>();
        const register = mutex.withPermits(1)(
          Effect.gen(function* () {
            if (state._tag === "Failed") return yield* Effect.fail(state.error);
            feeds.set(identifier, { messages, settled, confirmed: false });
            if (state._tag === "Open")
              yield* send(state.socket, { command: "subscribe", identifier }).pipe(
                Effect.tapError(() => Effect.sync(() => feeds.delete(identifier))),
              );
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

  const subscribe = Effect.fn("GitlabSocket.subscribe")(function* (
    identifier: ChannelIdentifier,
  ): Effect.fn.Return<Stream.Stream<Json, SourceError>, SourceError, Scope.Scope> {
    const acquireChannel = yield* RcRef.get(connection);
    return yield* acquireChannel(JSON.stringify(identifier));
  });

  return {
    subscribe,
    health: SubscriptionRef.changes(healthRef),
  };
});

export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const identity = yield* GitlabAuth.Service;
    return Service.of(
      yield* makeGitlabSocket({
        url: `wss://${identity.host}/-/cable`,
        headers: identity.identity.pipe(
          Effect.map((value) => ({
            Authorization: `Bearer ${Redacted.value(value.token)}`,
            Origin: `https://${identity.host}`,
          })),
        ),
      }),
    );
  }),
);

export * as GitlabSocket from "./socket.ts";
