import { expect, test, vi } from "vitest";
import { Effect, Layer, Queue, Redacted, Schema, Stream } from "effect";
import type { GetInput } from "../../src/source/tool.ts";
import { GitlabSocket } from "../../src/gitlab/socket.ts";
import { GitlabClient } from "../../src/gitlab/client.ts";
import { GitlabAuth } from "../../src/gitlab/auth.ts";
import { Gitlab } from "../../src/gitlab/source.ts";
import type { GitlabIdentity } from "../../src/gitlab/token.ts";
import { Health, type SourceError } from "../../src/source/contract.ts";
import { connect } from "../support.ts";

const identity: GitlabIdentity = {
  token: Redacted.make("test-token"),
  userId: 256,
  username: "tester",
};

const NotesOutput = Schema.Struct({ note: Schema.Struct({ id: Schema.Finite }) });

test("reconciles backdated notes without replaying the baseline or page duplicates", async () => {
  let armed = false;
  let reads = 0;
  const pageOne = [{ id: 16 }, ...Array.from({ length: 99 }, (_, i) => ({ id: 12 - i }))];
  const client: GitlabClient.Interface = {
    get: (input) => {
      if (!input.path.endsWith("/notes")) return Effect.succeed({ id: 48090, project_id: 599 });
      reads++;
      if (!armed) return Effect.succeed([{ id: 12 }, { id: 15 }]);
      return Effect.succeed(input.query?.page === 1 ? pageOne : [{ id: 16 }, { id: 17 }]);
    },
  };
  const queuePromise = Promise.withResolvers<Queue.Queue<Schema.Json, SourceError>>();
  const socket: GitlabSocket.Interface = {
    subscribe: () =>
      Effect.gen(function* () {
        const queue = yield* Queue.unbounded<Schema.Json, SourceError>();
        queuePromise.resolve(queue);
        return Stream.fromQueue(queue);
      }),
    health: Stream.succeed(Health.Live()),
  };
  const source = await Effect.runPromise(
    Gitlab.source.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(
            GitlabAuth.Service,
            GitlabAuth.Service.of({ host: "gitlab.test", identity: Effect.succeed(identity) }),
          ),
          Layer.succeed(GitlabClient.Service, GitlabClient.Service.of(client)),
          Layer.succeed(GitlabSocket.Service, GitlabSocket.Service.of(socket)),
        ),
      ),
    ),
  );
  const h = await connect({ sources: [source], harness: "claude" });
  try {
    await h.call("watch", {
      event: "gitlab.noteable.notes_changed",
      id: "comments",
      target: "group/project!32",
      code: "return input.event.data;",
    });
    const queue = await queuePromise.promise;
    await vi.waitFor(() => expect(reads).toBeGreaterThanOrEqual(2));
    armed = true;
    await Effect.runPromise(Queue.offer(queue, { event: "updated" }));
    await vi.waitFor(() =>
      expect(h.channel.some((wake) => wake.content.includes('"id":17'))).toBe(true),
    );
    expect(
      h.channel.map(
        (wake) => Schema.decodeUnknownSync(NotesOutput)(JSON.parse(wake.content)).note.id,
      ),
    ).toEqual([16, 17]);
  } finally {
    await h.close();
  }
});

test("delivers new notes and system notes once", async () => {
  const recipe = "return input.event.data;";
  const responses: Array<Schema.Json> = [
    [{ id: 12, system: false, body: "before arming" }],
    [
      { id: 14, system: false, body: "the first new comment" },
      { id: 13, system: true, body: "added a label" },
      { id: 12, system: false, body: "before arming" },
    ],
    [
      { id: 14, system: false, body: "the first new comment" },
      { id: 13, system: true, body: "added a label" },
      { id: 12, system: false, body: "before arming" },
    ],
    [{ id: 16, system: true, body: "assigned" }],
    [
      { id: 17, system: false, body: "a later comment" },
      { id: 14, system: false, body: "the first new comment" },
    ],
  ];
  const responseCount = responses.length - 1;
  const queuePromise = Promise.withResolvers<Queue.Queue<Schema.Json, SourceError>>();
  const gets: Array<GetInput> = [];
  const client: GitlabClient.Interface = {
    get: (input) => {
      if (input.path === "/projects/group%2Fproject/merge_requests/32")
        return Effect.succeed({ id: 48090, project_id: 599 });
      gets.push(input);
      return Effect.succeed(responses.shift() ?? []);
    },
  };
  const socket: GitlabSocket.Interface = {
    subscribe: () =>
      Effect.gen(function* () {
        const queue = yield* Queue.unbounded<Schema.Json, SourceError>();
        queuePromise.resolve(queue);
        return Stream.fromQueue(queue);
      }),
    health: Stream.succeed(Health.Live()),
  };
  const source = await Effect.runPromise(
    Gitlab.source.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(
            GitlabAuth.Service,
            GitlabAuth.Service.of({ host: "gitlab.test", identity: Effect.succeed(identity) }),
          ),
          Layer.succeed(GitlabClient.Service, GitlabClient.Service.of(client)),
          Layer.succeed(GitlabSocket.Service, GitlabSocket.Service.of(socket)),
        ),
      ),
    ),
  );
  const h = await connect({ sources: [source], harness: "claude" });
  try {
    await h.call("watch", {
      event: "gitlab.noteable.notes_changed",
      id: "comments",
      target: "group/project!32",
      code: recipe,
    });
    const queue = await queuePromise.promise;
    for (let index = 0; index < responseCount; index += 1) {
      await Effect.runPromise(Queue.offer(queue, { event: "updated" }));
    }
    await vi.waitFor(() =>
      expect(h.channel.some((wake) => wake.content.includes('"id":17'))).toBe(true),
    );
    const delivered = h.channel.map(
      (wake) => Schema.decodeUnknownSync(NotesOutput)(JSON.parse(wake.content)).note.id,
    );
    expect(delivered).toEqual([13, 14, 16, 17]);
    expect(gets.length).toBeGreaterThanOrEqual(responseCount + 1);
    expect(gets[0]).toEqual({
      path: "/projects/599/merge_requests/32/notes",
      query: { sort: "desc", order_by: "created_at", per_page: 100, page: 1 },
    });
  } finally {
    await h.close();
  }
});

test("watches sharing a channel keep separate arming cursors", async () => {
  let notes: Array<Schema.JsonObject> = [{ id: 1, system: false }];
  let reads = 0;
  let subscriptions = 0;
  const queuePromise = Promise.withResolvers<Queue.Queue<Schema.Json, SourceError>>();
  const client: GitlabClient.Interface = {
    get: (input) => {
      if (!input.path.endsWith("/notes")) return Effect.succeed({ id: 48090, project_id: 599 });
      reads++;
      return Effect.succeed(input.query?.per_page === 1 ? notes.slice(0, 1) : notes);
    },
  };
  const socket: GitlabSocket.Interface = {
    subscribe: () =>
      Effect.gen(function* () {
        subscriptions++;
        const queue = yield* Queue.unbounded<Schema.Json, SourceError>();
        queuePromise.resolve(queue);
        return Stream.fromQueue(queue);
      }),
    health: Stream.succeed(Health.Live()),
  };
  const source = await Effect.runPromise(
    Gitlab.source.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(
            GitlabAuth.Service,
            GitlabAuth.Service.of({ host: "gitlab.test", identity: Effect.succeed(identity) }),
          ),
          Layer.succeed(GitlabClient.Service, GitlabClient.Service.of(client)),
          Layer.succeed(GitlabSocket.Service, GitlabSocket.Service.of(socket)),
        ),
      ),
    ),
  );
  const h = await connect({ sources: [source], harness: "claude" });
  try {
    const arm = (id: string) =>
      h.call("watch", {
        event: "gitlab.noteable.notes_changed",
        id,
        target: "group/project!32",
        code: `return { watch: "${id}", note: input.event.data.note };`,
      });
    await arm("first");
    await vi.waitFor(() => expect(reads).toBeGreaterThanOrEqual(2));
    notes = [{ id: 2, system: true }, ...notes];
    const queue = await queuePromise.promise;
    await Effect.runPromise(Queue.offer(queue, { event: "updated" }));
    await vi.waitFor(() =>
      expect(h.channel.some((wake) => wake.content.includes('"id":2'))).toBe(true),
    );
    await arm("second");
    await vi.waitFor(() => expect(reads).toBeGreaterThanOrEqual(5));
    notes = [{ id: 3, system: false }, ...notes];
    await Effect.runPromise(Queue.offer(queue, { event: "updated" }));
    await vi.waitFor(() =>
      expect(h.channel.filter((wake) => wake.content.includes('"id":3'))).toHaveLength(2),
    );
    expect(h.channel.map((wake) => JSON.parse(wake.content))).toEqual([
      { watch: "first", note: { id: 2, system: true } },
      expect.objectContaining({ note: { id: 3, system: false } }),
      expect.objectContaining({ note: { id: 3, system: false } }),
    ]);
    expect(subscriptions).toBe(1);
  } finally {
    await h.close();
  }
});
