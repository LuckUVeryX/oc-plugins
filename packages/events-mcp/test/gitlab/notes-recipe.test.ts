import { Effect, Queue, Redacted, type Schema, Stream } from "effect";
import { expect, onTestFinished, test, vi } from "vitest";

import { GitlabAuth } from "../../src/gitlab/auth.ts";
import { GitlabClient } from "../../src/gitlab/client.ts";
import { GitlabSocket } from "../../src/gitlab/socket.ts";
import { Gitlab } from "../../src/gitlab/source.ts";
import { Health } from "../../src/source/contract.ts";
import type { GetInput } from "../../src/source/tool.ts";
import { connect } from "../support.ts";

const setup = async (read: (input: GetInput) => Schema.Json) => {
  const queue = await Effect.runPromise(Queue.unbounded<Schema.Json>());
  const source = await Effect.runPromise(
    Gitlab.source.pipe(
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
              ? { id: 48090, project_id: 599 }
              : read(input),
          ),
      }),
      Effect.provideService(GitlabSocket.Service, {
        subscribe: () => Effect.succeed(Stream.fromQueue(queue)),
        health: Stream.succeed(Health.Live()),
      }),
    ),
  );
  const h = await connect({ sources: [source], harness: "claude" });
  onTestFinished(() => h.close());
  return {
    arm: (id: string) =>
      h.call("watch", {
        event: "gitlab.noteable.notes_changed",
        id,
        target: "group/project!32",
        code: "return input.event.data.note",
      }),
    update: () => Effect.runPromise(Queue.offer(queue, { event: "updated" })),
    notes: (id: string) =>
      h.channel
        .filter((wake) => wake.meta?.watch_id === id)
        .map((wake) => JSON.parse(wake.content)),
  };
};

test("reconciles backdated notes without replaying the baseline or page duplicates", async () => {
  const pageOne = [{ id: 17 }, ...Array.from({ length: 99 }, (_, i) => ({ id: 12 - i }))];
  const reads: GetInput[] = [];
  const h = await setup((input) => {
    reads.push(input);
    if (reads.length === 1) return [{ id: 12 }, { id: 15 }];
    return input.query?.page === 1 ? pageOne : [{ id: 17 }, { id: 16 }];
  });
  await h.arm("comments");
  await vi.waitFor(() => expect(h.notes("comments")).toEqual([{ id: 16 }, { id: 17 }]));
  expect(reads[0]).toEqual({
    path: "/projects/599/merge_requests/32/notes",
    query: { sort: "desc", order_by: "created_at", per_page: 100, page: 1 },
  });
});

test("watches sharing a channel keep separate arming cursors", async () => {
  const notes = [{ id: 1, system: false }];
  let reads = 0;
  const h = await setup(() => {
    reads++;
    return [...notes];
  });
  await h.arm("first");
  await vi.waitFor(() => expect(reads).toBeGreaterThanOrEqual(2));
  const system = { id: 2, system: true };
  notes.unshift(system);
  await h.update();
  await vi.waitFor(() => expect(h.notes("first")).toEqual([system]));
  await h.arm("second");
  await vi.waitFor(() => expect(reads).toBeGreaterThanOrEqual(5));
  const comment = { id: 3, system: false };
  notes.unshift(comment);
  await h.update();
  await vi.waitFor(() => {
    expect(h.notes("first")).toEqual([system, comment]);
    expect(h.notes("second")).toEqual([comment]);
  });
});
