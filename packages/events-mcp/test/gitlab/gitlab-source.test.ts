import { expect, it } from "@effect/vitest";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import type * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { GitlabAuth } from "../../src/gitlab/auth.ts";
import { GitlabClient } from "../../src/gitlab/client.ts";
import * as GitlabSocket from "../../src/gitlab/socket.ts";
import { Gitlab } from "../../src/gitlab/source.ts";
import { Health } from "../../src/source/contract.ts";

const subscribe = Effect.fnUntraced(function* subscribe(
  name: string,
  params: Schema.JsonObject,
  ...messages: Schema.Json[]
) {
  const identifiers: Schema.Json[] = [];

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
      get: () => Effect.die(new Error("subscribe never reads GitLab")),
    }),
    Effect.provideService(GitlabSocket.Service, {
      subscribe: (identifier) => {
        identifiers.push(identifier);

        return Effect.succeed(Stream.fromIterable(messages));
      },
      health: Stream.succeed(Health.Live()),
    }),
  );

  const event = Array.findFirst(source.events, (candidate) => candidate.name === name);

  if (Option.isNone(event)) {
    return yield* Effect.die(new Error(`missing event ${name}`));
  }

  const feed = yield* event.value.subscribe(params);

  return { identifiers, events: yield* Stream.runCollect(feed.events) };
});

it.effect("drops the initial null and delivers the next pipeline update", () =>
  Effect.gen(function* pipelineUpdate() {
    const pipeline = {
      id: "gid://gitlab/Ci::Pipeline/463669",
      status: "FAILED",
      updatedAt: "2026-11-21T08:00:00Z",
    };

    const { events } = yield* subscribe(
      "ciPipelineStatusesUpdated",
      { projectFullPath: "group/project" },
      { result: { data: { ciPipelineStatusesUpdated: null } }, more: true },
      { result: { data: { ciPipelineStatusesUpdated: pipeline } }, more: true },
    );

    const payloads = pipe(
      events,
      Array.map((event) => event.payload),
    );

    expect(payloads).toEqual([pipeline]);
    expect(events[0]?.id).toBeUndefined();
  }),
);

it.effect("subscribes to a merge request's notes and maps an updated signal", () =>
  Effect.gen(function* notesUpdate() {
    const params = {
      projectId: 599,
      noteableType: "merge_request",
      noteableId: 48_090,
      noteableIid: 32,
    };

    const { identifiers, events } = yield* subscribe("noteable.notes_changed", params, {
      event: "updated",
    });

    expect(identifiers).toEqual([
      {
        channel: "Noteable::NotesChannel",
        project_id: 599,
        group_id: null,
        noteable_type: "merge_request",
        noteable_id: 48_090,
      },
    ]);
    expect(events[0]?.payload).toEqual({ event: "updated", ...params });
    expect(events[0]?.id).toBeUndefined();
    expect(events[0]?.occurredAt).toBeUndefined();
  }),
);

it.effect("delivers a merge request event whose updatedAt is old", () =>
  Effect.gen(function* mergeRequestUpdate() {
    yield* TestClock.setTime(Date.UTC(2026, 0, 1));
    const id = "gid://gitlab/MergeRequest/1";
    const update = { id, iid: "32", updatedAt: "2000-01-01T05:00:00Z", approved: true };

    const { events } = yield* subscribe(
      "mergeRequestMergeStatusUpdated",
      { issuableId: id },
      { result: { data: { mergeRequestMergeStatusUpdated: update } }, more: true },
    );

    expect(events[0]?.payload).toMatchObject(update);
  }),
);
