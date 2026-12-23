import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { vi } from "vitest";

import * as GitlabAuth from "../../src/gitlab/auth.ts";
import * as GitlabClient from "../../src/gitlab/client.ts";
import * as GitlabSocket from "../../src/gitlab/socket.ts";
import * as Gitlab from "../../src/gitlab/source.ts";
import { Health } from "../../src/source/contract.ts";
import type { GetInput } from "../../src/source/tool.ts";
import { scopedConnection } from "../support.ts";

const decodeNote = Schema.decodeResult(Schema.fromJsonString(Schema.JsonObject));

const setup = Effect.fnUntraced(function* setup(read: (input: GetInput) => Schema.Json) {
  const queue = yield* Queue.unbounded<Schema.Json>();

  const source = yield* Gitlab.source.pipe(
    Effect.provideService(GitlabAuth.Service, {
      host: "gitlab.test",
      identity: Effect.succeed({
        token: Redacted.make("test-token"),
        userId: 256,
        username: "tester",
      }),
    }),
    Effect.provideService(GitlabClient.Service, {
      get: (input) =>
        Effect.succeed(
          input.path === "/projects/group%2Fproject/merge_requests/32"
            ? { id: 48_090, project_id: 599 }
            : read(input),
        ),
    }),
    Effect.provideService(GitlabSocket.Service, {
      subscribe: () => Effect.succeed(Stream.fromQueue(queue)),
      health: Stream.succeed(Health.Live()),
    }),
  );

  const h = yield* scopedConnection({ sources: [source], harness: "claude" });

  return {
    arm: (id: string) =>
      h.call("watch", {
        event: "gitlab.noteable.notes_changed",
        id,
        target: "group/project!32",
        code: "return input.event.data.note",
      }),
    update: () => Queue.offer(queue, { event: "updated" }),
    notes: (id: string) => {
      const found: Schema.JsonObject[] = [];

      for (const wake of h.channel) {
        if (wake.meta?.["watch_id"] === id) {
          found.push(Result.getOrThrow(decodeNote(wake.content)));
        }
      }

      return found;
    },
  };
});

const waitFor = (check: () => void) => Effect.promise(() => vi.waitFor(check));

it.live("reconciles backdated notes without replaying the baseline or page duplicates", () =>
  Effect.gen(function* reconcile() {
    const pageOne = [{ id: 117 }, ...Array.from({ length: 99 }, (_, i) => ({ id: 112 - i }))];
    const reads: GetInput[] = [];

    const h = yield* setup((input) => {
      reads.push(input);

      if (reads.length === 1) {
        return [{ id: 112 }, { id: 115 }];
      }

      return input.query?.["page"] === 1 ? pageOne : [{ id: 117 }, { id: 116 }];
    });

    yield* h.arm("comments");
    yield* waitFor(() => {
      expect(h.notes("comments")).toEqual([{ id: 116 }, { id: 117 }]);
    });
    expect(reads[0]).toEqual({
      path: "/projects/599/merge_requests/32/notes",
      query: { sort: "desc", order_by: "created_at", per_page: 100, page: 1 },
    });
  }),
);

it.live("watches sharing a channel keep separate arming cursors", () =>
  Effect.gen(function* shared() {
    const notes = [{ id: 1, system: false }];
    let reads = 0;

    const h = yield* setup(() => {
      reads += 1;

      return [...notes];
    });

    yield* h.arm("first");
    yield* waitFor(() => {
      expect(reads).toBeGreaterThanOrEqual(2);
    });
    const system = { id: 2, system: true };
    notes.unshift(system);
    yield* h.update();
    yield* waitFor(() => {
      expect(h.notes("first")).toEqual([system]);
    });
    yield* h.arm("second");
    yield* waitFor(() => {
      expect(reads).toBeGreaterThanOrEqual(5);
    });
    const comment = { id: 3, system: false };
    notes.unshift(comment);
    yield* h.update();
    yield* waitFor(() => {
      expect(h.notes("first")).toEqual([system, comment]);
      expect(h.notes("second")).toEqual([comment]);
    });
  }),
);
