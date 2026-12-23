import { it } from "@effect/vitest";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Latch from "effect/Latch";
import { expect, vi } from "vitest";

import { makeRunCode } from "../../src/code/code.ts";
import { scopedConnection } from "../support.ts";

it.live("a watch's code drops, rewrites, and fails events independently of other watches", () =>
  Effect.gen(function* runWatch() {
    const stdout = vi.spyOn(console, "log");
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        stdout.mockRestore();
      }),
    );
    const entered = yield* Latch.make();
    const exited = yield* Deferred.make<boolean>();

    const slow = "while (true) {}";

    const h = yield* scopedConnection({
      harness: "claude",
      makeRunCode: (options) => {
        const run = makeRunCode(options);

        if (options.code !== slow) {
          return run;
        }

        return (event) =>
          entered.open.pipe(
            Effect.andThen(run(event)),
            Effect.onExit((exit) =>
              Deferred.succeed(exited, Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)),
            ),
          );
      },
    });

    const wakes = (id: string) =>
      pipe(
        h.channel,
        Array.flatMap((wake) => (wake.meta?.["watch_id"] === id ? [wake.content] : [])),
      );

    yield* h.watch("raw", "return input.event.eventId");
    yield* h.watch(
      "filtered",
      'const { eventId, data } = input.event; if (data.message.chat_id !== "match" || eventId === "suppressed") return null; if (eventId === "failed") throw new Error("failure"); return data.message.chat_id',
    );

    const publish = (eventId: string, chat = "match") => {
      h.publish({ eventId, payload: { message: { chat_id: chat } } });
    };

    publish("one", "other");
    publish("two");
    publish("suppressed");
    publish("failed");
    publish("sentinel");
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(wakes("filtered")).toHaveLength(2);
      }),
    );
    expect(wakes("filtered")).toEqual(["match", expect.stringContaining("code failed on failed:")]);
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(wakes("raw")).toEqual(["one", "two", "suppressed", "failed", "sentinel"]);
      }),
    );
    expect(stdout).not.toHaveBeenCalled();
    yield* h.watch("slow", slow);
    publish("slow-event");
    yield* entered.await;
    yield* h.call("unwatch", { id: "slow" });
    const interrupted = yield* Deferred.await(exited);
    expect(interrupted).toBe(true);
    publish("after-stop");
    yield* Effect.promise(() =>
      vi.waitFor(() => {
        expect(wakes("raw")).toContain("after-stop");
      }),
    );
    expect(wakes("filtered")).toHaveLength(2);
    expect(wakes("slow")).toEqual([]);
  }),
);
