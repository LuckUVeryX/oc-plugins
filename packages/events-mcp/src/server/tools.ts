import type { McpServer } from "@modelcontextprotocol/server";
import { fromJsonSchema } from "@modelcontextprotocol/server";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Latch from "effect/Latch";
import type * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import type { RunCode } from "../code/code.ts";
import { WakeFailed } from "../harness/harness.ts";
import type { Send, Tools } from "../harness/harness.ts";
import type { Notification } from "../watch/watch.ts";
import { decode, decodeExpiry, inputDocument, Invalid, Unwatch, watchInput } from "./arguments.ts";
import type { Code } from "./arguments.ts";
import { render, text, toolResult } from "./result.ts";
import type { Arm, Catalogue } from "./server.ts";

export interface Watch {
  readonly view: {
    readonly event: string;
    readonly startedAt: string;
    readonly expiresAt: string;
    readonly arguments: Schema.JsonObject;
    readonly params?: Schema.JsonObject;
  };
  readonly stop: Effect.Effect<void>;
}

export const registerTools = (options: {
  readonly server: McpServer;
  readonly harness: Tools;

  readonly scope: Scope.Scope;
  readonly run: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>;
  readonly arm: Arm;

  readonly watches: Map<string, Watch>;
  readonly compile: (code: Code) => Effect.Effect<RunCode>;
  readonly catalogue: Catalogue;
  readonly toolPaths: readonly string[];
  readonly defaultExpiresInSeconds: number;
}) => {
  const { server, harness, run, arm, watches } = options;

  const send: Send = (notification) =>
    Effect.tryPromise({
      try: () => server.server.notification(notification),
      catch: (cause) =>
        WakeFailed.make({ cause, message: cause instanceof Error ? cause.message : String(cause) }),
    });

  const ToolInput = watchInput({
    session: harness.watchParams.fields,
    toolPaths: options.toolPaths,
    defaultExpiresInSeconds: options.defaultExpiresInSeconds,
  });

  const decodeWatch = decode(ToolInput);

  server.registerTool(
    "watches",
    {
      description:
        "List every open watch from every session with its event, arguments, and expiry, so you can reuse the arguments or find a watch by its id. A watch armed with target also lists the params the target resolved to. A watch that already ended is not listed.",
    },
    () =>
      run(
        text({
          watches: pipe(
            Array.fromIterable(watches),
            Array.map(([id, watch]) => ({ id, ...watch.view })),
          ),
        }),
      ),
  );
  server.registerTool(
    "unwatch",
    {
      description:
        "End a watch early and wait until it has closed. Returns { id, stopped }. stopped is false when no open watch has that id.",
      inputSchema: Unwatch.pipe(inputDocument, fromJsonSchema<typeof Unwatch.Type>),
    },
    ({ id }) =>
      run(
        Effect.gen(function* stopWatch() {
          const watch = watches.get(id);

          if (watch !== undefined) {
            yield* watch.stop;
          }

          return yield* text({ id, stopped: watch !== undefined });
        }),
      ),
  );

  server.registerTool(
    "list_events",
    {
      description:
        "List the events you can watch, with each event's arguments and payload. Read it before you arm a watch.",
    },
    () => run(text({ events: options.catalogue })),
  );
  server.registerTool(
    "watch",
    {
      description:
        "Arm a watch and return once it is live. Each event the code does not drop reaches this session as the code's result, until the watch expires or you stop it. Read the event's payload from list_events before you write the code.",
      inputSchema: ToolInput.pipe(inputDocument, fromJsonSchema<Schema.JsonObject>),
    },
    (input) =>
      run(
        toolResult(
          Effect.gen(function* startWatch() {
            const {
              event: name,
              id,
              expiresInSeconds,
              target,
              code,
              ...session
            } = yield* decodeWatch(input);

            const deliver = yield* harness
              .bind(send, session)
              .pipe(
                Effect.mapError((error) =>
                  Invalid.make({ reason: "Session", message: error.message }),
                ),
              );

            const armed = yield* arm(name, target);

            const runCode = yield* options.compile(code);
            const startedAt = yield* DateTime.now;
            const expiresAt = yield* decodeExpiry({ startedAt, seconds: expiresInSeconds });

            const details = {
              event: armed.event,
              startedAt: DateTime.formatIso(startedAt),
              expiresAt: DateTime.formatIso(expiresAt),
              arguments: input,
            };

            const view: Watch["view"] =
              target === undefined ? details : { ...details, params: armed.params };

            const stop = yield* Deferred.make<string>();

            const claim = Effect.acquireRelease(
              Effect.withFiber((fiber) => {
                if (watches.has(id)) {
                  return Effect.fail(
                    Invalid.make({
                      reason: "DuplicateId",
                      message: "id is already open in this or another session; choose another id",
                    }),
                  );
                }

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

            const wake = (message: string) => deliver({ id, event: armed.event, text: message });

            const ready = yield* Latch.make();

            const notify = (notification: Notification) => {
              switch (notification.type) {
                case "active":
                case "error": {
                  return ready.open;
                }

                case "heartbeat": {
                  return Effect.void;
                }

                case "event": {
                  return render(notification.data).pipe(
                    Effect.flatMap(wake),
                    Effect.catchTag(["Harness.WakeFailed", "SchemaError"], (failure) =>
                      Deferred.succeed(stop, `Wake failed: ${failure.message}`).pipe(Effect.asVoid),
                    ),
                  );
                }

                case "terminated": {
                  if (notification.reason === "Stopped") {
                    return Effect.void;
                  }

                  return wake(`Watch ${id} ended: ${notification.reason}`).pipe(
                    Effect.catchTag("Harness.WakeFailed", (failure) =>
                      Effect.logWarning(`Termination wake failed: ${failure.message}`),
                    ),
                  );
                }

                default: {
                  const _exhaustive: never = notification;

                  return _exhaustive;
                }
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

            const ended = yield* Effect.raceFirst(ready.await, Fiber.join(fiber));
            const { params } = view;

            const result = ended === undefined ? { id, expiresAt: view.expiresAt } : { id, ended };

            return params === undefined ? result : { ...result, params };
          }),
        ),
      ),
  );
};
