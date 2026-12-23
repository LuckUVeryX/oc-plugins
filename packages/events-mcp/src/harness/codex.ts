import { homedir } from "node:os";

import * as Config from "effect/Config";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

import { AppServer } from "./codex-app-server.ts";
import { instructions, listEventsInstructions, variants, WakeFailed } from "./harness.ts";
import type { Tools, Wake } from "./harness.ts";

const ThreadId = Schema.Struct({
  threadId: Schema.NonEmptyString.annotate({
    description:
      'This Codex thread\'s id. Read it with printf %s "$CODEX_THREAD_ID" in your shell and pass the exact value. A wake starts a turn in this thread.',
  }),
});

const socketPath = Effect.gen(function* resolveSocketPath() {
  const home = yield* Config.String("CODEX_HOME").pipe(
    Config.withDefault(`${homedir()}/.codex`),
    Effect.orDie,
  );

  const prefix = home === "" || String.endsWith("/")(home) ? home : `${home}/`;

  return `${prefix}app-server-control/app-server-control.sock`;
});

export const harness: Tools = variants.Tools({
  capabilities: {},
  instructions: instructions({
    arm: listEventsInstructions,
    wakes: [
      'Pass threadId to the watch tool. Read it in this thread\'s shell with printf %s "$CODEX_THREAD_ID" and pass the exact value. Codex does not tell this server which thread it serves, and a watch with a missing or unknown threadId fails.',
      "Wakes arrive as a new user turn in this thread. They are one-way. Act on the wake in that turn.",
    ],
  }),
  watchParams: ThreadId,
  bind: Effect.fnUntraced(function* bind(_, session) {
    const { threadId } = yield* Schema.decodeUnknownEffect(ThreadId)(session).pipe(
      Effect.mapError((cause) => WakeFailed.make({ message: cause.message, cause })),
    );

    const path = yield* socketPath;
    yield* AppServer.checkThread(path, threadId);

    return Effect.fnUntraced(function* wake({ id, text }: Wake) {
      yield* AppServer.queue(path, {
        threadId,
        text,
        clientUserMessageId: `${id}:${yield* Effect.sync(() => SecureRandom.uuidV4Unsafe())}`,
      });
    });
  }),
});
