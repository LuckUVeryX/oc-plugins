import { it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Schema from "effect/Schema";
import { expect, vi } from "vitest";

import { makeRunCode, makeWatchState } from "../../src/code/code.ts";
import { makeGetTool } from "../../src/lark/get.ts";
import { SourceName } from "../../src/source/contract.ts";
import { scopedConnection, unusedDecide } from "../support.ts";

it.live("Lark failure stops the watch without leaking content to stderr", () =>
  Effect.gen(function* watchFailure() {
    const log = vi.spyOn(console, "error");
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        log.mockRestore();
      }),
    );

    const h = yield* scopedConnection({
      harness: "claude",
      request: () =>
        Promise.reject(
          Object.assign(new Error("scope denied"), {
            response: { data: { code: 99_991_672, msg: "fake secret scope message" } },
          }),
        ),
    });

    yield* h.watch("first", 'return await tools.lark.get({path:"/im/v1/messages"})');
    h.publish({ eventId: "scope-event", payload: { text: "private message" } });
    yield* h.nextWake;
    expect(h.channel).toHaveLength(1);
    expect(h.channel[0]?.content).toContain(
      "code failed on scope-event: ToolFailure: Error: Lark API 99991672: fake secret scope message",
    );

    const output = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(
      log.mock.calls,
    );

    expect(output).toContain('"eventId":"scope-event"');
    expect(output).not.toContain("fake secret");
    expect(output).not.toContain("private message");
  }),
);

it.live("timeout aborts an in-flight Lark request", () =>
  Effect.gen(function* watchTimeout() {
    const started = yield* Latch.make();
    const aborted = yield* Latch.make();

    const h = yield* scopedConnection({
      harness: "claude",
      eventTimeoutSeconds: 1,
      request: (_input, signal) => {
        const pending = Promise.withResolvers<never>();
        signal.addEventListener(
          "abort",
          () => {
            aborted.openUnsafe();
            pending.reject(new Error("aborted"));
          },
          { once: true },
        );
        started.openUnsafe();

        return pending.promise;
      },
    });

    yield* h.watch("first", 'return await tools.lark.get({path:"/im/v1/messages"})');
    h.publish({ eventId: "blocked-request", payload: {} });
    yield* started.await;
    yield* h.nextWake;
    expect(h.channel).toHaveLength(1);
    expect(h.channel[0]?.content).toBe(
      "Watch first ended: code failed on blocked-request: TimeoutError: Operation timed out after '1s'",
    );
    yield* aborted.await.pipe(Effect.timeout("2 seconds"));
  }),
);

it.effect("Lark GET rejects unsafe paths", () =>
  Effect.gen(function* unsafePaths() {
    const request = vi.fn<import("../../src/lark/get.ts").LarkRequester>();
    const now = yield* DateTime.now;

    for (const path of [
      "/im/../users",
      "/im//users",
      "/im/%2e",
      "/im/\\users",
      "/im?x=1",
      "/im#x",
      "https://evil.test",
    ]) {
      const encoded = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.String))(path);

      const run = makeRunCode({
        code: `return await tools.lark.get({ path: ${encoded} })`,
        sources: [
          {
            name: SourceName.make("lark"),
            tools: { get: makeGetTool(request) },
            events: [],
            instructions: "",
          },
        ],
        state: yield* makeWatchState,
        decide: unusedDecide,
      });

      const error = yield* Effect.flip(
        run({ eventId: "event", timestamp: DateTime.formatIso(now), data: {} }),
      );

      expect(error).toBeDefined();
    }

    expect(request).not.toHaveBeenCalled();
  }),
);
