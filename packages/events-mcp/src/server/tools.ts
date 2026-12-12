// Claude Code and Codex have no MCP events, so they arm watches through tools and the
// server wakes the session itself. Delete this file once they support MCP events.
import { fromJsonSchema, type McpServer } from "@modelcontextprotocol/server";
import { Cause, Clock, Deferred, Effect, Fiber, Latch, Schema, type Scope } from "effect";
import { decode, inputDocument, Invalid, Unwatch, watchInput } from "./arguments.ts";
import { text, toolResult } from "./result.ts";
import type { Arm } from "./server.ts";
import type { Source } from "../source/contract.ts";
import type { Decide } from "../decision/decision-model.ts";
import { makeRunCode, makeWatchState } from "../code/code.ts";
import { bytes, MAX_CODE_BYTES } from "../limits.ts";
import type { Notification } from "../watch/watch.ts";
import { type Send, type Tools, WakeFailed } from "../harness/harness.ts";

export interface Watch {
  readonly view: {
    readonly event: string;
    readonly startedAt: string;
    readonly expiresAt: string;
    readonly arguments: Record<string, unknown>;
    readonly params?: Schema.JsonObject;
  };
  readonly stop: Effect.Effect<void>;
}

const wakeText = (data: Schema.Json) => (typeof data === "string" ? data : JSON.stringify(data));

export const registerTools = (options: {
  readonly server: McpServer;
  readonly harness: Tools;
  /** Owns every watch this connection arms; closing it ends them. */
  readonly scope: Scope.Scope;
  readonly run: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>;
  readonly arm: Arm;
  /** Every open watch in the hub, shared by all connections. */
  readonly watches: Map<string, Watch>;
  readonly sources: ReadonlyArray<Source>;
  readonly decide: Decide;
  readonly catalogue: () => ReadonlyArray<unknown>;
  readonly toolPaths: ReadonlyArray<string>;
  readonly defaultExpiresInSeconds: number;
}) => {
  const { server, harness, run, arm, watches } = options;
  const send: Send = (notification) =>
    Effect.tryPromise({
      try: () => server.server.notification(notification),
      catch: (cause) =>
        new WakeFailed({ message: cause instanceof Error ? cause.message : String(cause) }),
    });
  const ToolInput = watchInput(harness.watchParams.fields, options);
  const decodeWatch = decode(ToolInput);

  server.registerTool(
    "watches",
    {
      description:
        "List every open watch from every session with its event, arguments, and expiry, so you can reuse the arguments or find a watch by its id. A watch armed with target also lists the params the target resolved to. A watch that already ended is not listed.",
    },
    () =>
      text({
        watches: [...watches].map(([id, watch]) => ({ id, ...watch.view })),
      }),
  );
  server.registerTool(
    "unwatch",
    {
      description:
        "End a watch early and wait until it has closed. Returns { id, stopped }. stopped is false when no open watch has that id.",
      inputSchema: fromJsonSchema<typeof Unwatch.Type>(inputDocument(Unwatch)),
    },
    ({ id }) =>
      run(
        Effect.gen(function* () {
          const watch = watches.get(id);
          if (watch) yield* watch.stop;
          return text({ id, stopped: watch !== undefined });
        }),
      ),
  );

  server.registerTool(
    "list_events",
    {
      description:
        "List the events you can watch, with each event's arguments and payload. Read it before you arm a watch.",
    },
    () => text({ events: options.catalogue() }),
  );
  server.registerTool(
    "watch",
    {
      description:
        "Arm a watch and return once it is live. Each event the code does not drop reaches this session as the code's result, until the watch expires or you stop it. Read the event's payload from list_events before you write the code.",
      inputSchema: fromJsonSchema<Record<string, unknown>>(inputDocument(ToolInput)),
    },
    (input) =>
      run(
        toolResult(
          Effect.gen(function* () {
            const {
              event: name,
              id,
              expiresInSeconds = options.defaultExpiresInSeconds,
              target,
              code,
              ...session
            } = yield* decodeWatch(input);
            if (harness.check !== undefined)
              yield* harness
                .check(session)
                .pipe(Effect.mapError((error) => new Invalid({ message: error.message })));
            if (bytes(code) > MAX_CODE_BYTES)
              return yield* Effect.fail(
                new Invalid({ message: `code exceeds ${MAX_CODE_BYTES} bytes; shorten it` }),
              );
            const armed = yield* arm(name, target);
            const runCode = makeRunCode({
              code,
              sources: options.sources,
              state: yield* makeWatchState,
              decide: options.decide,
            });
            const startedAt = yield* Clock.currentTimeMillis;
            const expiresAt = new Date(startedAt + expiresInSeconds * 1000).toJSON();
            if (expiresAt === null)
              return yield* Effect.fail(new Invalid({ message: "expiresInSeconds is too large" }));
            const view: Watch["view"] = {
              event: armed.event,
              startedAt: new Date(startedAt).toISOString(),
              expiresAt,
              arguments: input,
              ...(target === undefined ? {} : { params: armed.params }),
            };
            const stop = yield* Deferred.make<string>();
            const claim = Effect.acquireRelease(
              Effect.withFiber((fiber) => {
                if (watches.has(id))
                  return Effect.fail(
                    new Invalid({
                      message: "id is already open in this or another session; choose another id",
                    }),
                  );
                watches.set(id, {
                  view,
                  stop: Deferred.succeed(stop, "Stopped").pipe(
                    Effect.andThen(Fiber.await(fiber)),
                    Effect.asVoid,
                  ),
                });
                return Effect.void;
              }),
              () => Effect.sync(() => watches.delete(id)),
            );
            const until = Deferred.await(stop).pipe(
              Effect.timeoutOrElse({
                duration: `${expiresInSeconds} seconds`,
                orElse: () => Effect.succeed("Expired"),
              }),
            );
            const wake = (
              text: string,
              onFailure: (error: { readonly message: string }) => Effect.Effect<void>,
            ) =>
              harness
                .wake(send, { session, id, event: armed.event, text })
                .pipe(Effect.catchTag("Harness.WakeFailed", onFailure));
            const ready = yield* Latch.make();
            const notify = (notification: Notification) => {
              switch (notification.type) {
                case "active":
                case "error":
                  return ready.open;
                case "heartbeat":
                  return Effect.void;
                case "event":
                  return wake(wakeText(notification.data), (error) =>
                    Deferred.succeed(stop, `Wake failed: ${error.message}`).pipe(Effect.asVoid),
                  );
                case "terminated":
                  if (notification.reason === "Stopped") return Effect.void;
                  return wake(`Watch ${id} ended: ${notification.reason}`, (error) =>
                    Effect.logWarning(`Termination wake failed: ${error.message}`),
                  );
              }
            };
            const fiber = yield* claim.pipe(
              Effect.andThen(armed.run({ notify, until, runCode })),
              Effect.tapCause((cause) =>
                Cause.hasInterruptsOnly(cause)
                  ? Effect.void
                  : Effect.logWarning("Watch failed").pipe(
                      Effect.annotateLogs({ id, error: String(Cause.squash(cause)) }),
                    ),
              ),
              Effect.scoped,
              Effect.forkIn(options.scope),
            );
            // The connection can close before the watch fiber even starts.
            const ended = yield* Effect.raceFirst(ready.await, Fiber.join(fiber));
            const params = view.params;
            return {
              id,
              ...(ended === undefined ? { expiresAt: view.expiresAt } : { ended }),
              ...(params === undefined ? {} : { params }),
            };
          }),
        ),
      ),
  );
};
