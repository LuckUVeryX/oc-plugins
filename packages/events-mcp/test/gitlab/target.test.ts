import { Effect, Redacted, Schema, Stream } from "effect";
import { expect, test, vi } from "vitest";

import { GitlabAuth } from "../../src/gitlab/auth.ts";
import { GitlabClient } from "../../src/gitlab/client.ts";
import { GitlabSocket } from "../../src/gitlab/socket.ts";
import { Gitlab } from "../../src/gitlab/source.ts";
import type { GitlabIdentity } from "../../src/gitlab/token.ts";
import { Health, Rejected, Unavailable, type SourceError } from "../../src/source/contract.ts";
import { connect } from "../support.ts";

const identity: GitlabIdentity = {
  token: Redacted.make("test-token"),
  userId: 256,
  username: "tester",
};

const sha = "0123456789abcdef0123456789abcdef01234567";
const mergeRequest = {
  projectId: 599,
  noteableType: "merge_request",
  noteableId: 48090,
  noteableIid: 32,
};
const issue = { projectId: 599, noteableType: "issue", noteableId: 1183, noteableIid: 30 };

const resources: Readonly<Record<string, Schema.Json>> = {
  "/projects/group%2Fproject": { id: 599 },
  "/projects/group%2Fproject/merge_requests/32": { id: 48090, project_id: 599 },
  "/projects/group%2Fproject/issues/30": { id: 1183, project_id: 599 },
  "/projects/group%2Fproject/pipelines/463669": { id: 463669 },
  "/projects/group%2Fproject/jobs/77": { id: 77 },
  [`/projects/group%2Fproject/repository/commits/${sha}`]: { id: sha },
  "/projects/a%2Fb%2Fc%2Fproject/merge_requests/32": { id: 48090, project_id: 599 },
};

const setup = async (getError?: SourceError) => {
  const subscribe = vi.fn(() => Effect.succeed(Stream.never));
  const client: GitlabClient.Interface = {
    get: (input) => {
      if (getError !== undefined) return Effect.fail(getError);
      const body = input.path.endsWith("/notes") ? [] : resources[input.path];
      return body === undefined
        ? Effect.fail(new Rejected({ message: `GitLab HTTP 404 on ${input.path}: Not found` }))
        : Effect.succeed(body);
    },
  };
  const source = await Effect.runPromise(
    Gitlab.source.pipe(
      Effect.provideService(GitlabAuth.Service, {
        host: "gitlab.test",
        identity: Effect.succeed(identity),
      }),
      Effect.provideService(GitlabClient.Service, client),
      Effect.provideService(GitlabSocket.Service, {
        subscribe,
        health: Stream.succeed(Health.Live()),
      }),
    ),
  );
  return { source, subscribe };
};

const dropCode = { code: "return null" };

const rejectionOf = async (
  event: string,
  args: Record<string, unknown>,
  getError?: SourceError,
) => {
  const { source, subscribe } = await setup(getError);
  const h = await connect({ sources: [source] });
  try {
    const failure = Schema.decodeUnknownSync(
      Schema.Struct({ code: Schema.Finite, message: Schema.String }),
    )(await h.stream(args, event).done);
    expect(subscribe).not.toHaveBeenCalled();
    return failure;
  } finally {
    await h.close();
  }
};

const resolved = [
  [
    "gitlab.noteable.notes_changed",
    "https://gitlab.test/group/project/-/merge_requests/32",
    mergeRequest,
  ],
  ["gitlab.noteable.notes_changed", "/group/project/-/merge_requests/32", mergeRequest],
  [
    "gitlab.noteable.notes_changed",
    "https://gitlab.test/group%2Fproject/-/merge_requests/32",
    mergeRequest,
  ],
  ["gitlab.noteable.notes_changed", "https://gitlab.test/group/project/-/issues/30", issue],
  ["gitlab.noteable.notes_changed", "group/project#30", issue],
  ["gitlab.noteable.notes_changed", "https://gitlab.test/group/project/-/work_items/30", issue],
  [
    "gitlab.noteable.notes_changed",
    "https://gitlab.test/a/b/c/project/-/merge_requests/32",
    mergeRequest,
  ],
  [
    "gitlab.mergeRequestMergeStatusUpdated",
    "group/project!32",
    { issuableId: "gid://gitlab/MergeRequest/48090" },
  ],
  [
    "gitlab.ciPipelineStatusUpdated",
    "https://gitlab.test/group/project/-/pipelines/463669",
    { pipelineId: "gid://gitlab/Ci::Pipeline/463669" },
  ],
  [
    "gitlab.ciPipelineStatusUpdated",
    "group/project/-/pipelines/463669",
    { pipelineId: "gid://gitlab/Ci::Pipeline/463669" },
  ],
  [
    "gitlab.ciJobStatusUpdated",
    "https://gitlab.test/group/project/-/jobs/77",
    { jobId: "gid://gitlab/Ci::Build/77" },
  ],
  ["gitlab.ciPipelineStatusesUpdated", "group/project", { projectFullPath: "group/project" }],
  [
    "gitlab.ciPipelineStatusesUpdated",
    `https://gitlab.test/group/project/-/commit/${sha}`,
    { projectFullPath: "group/project", sha },
  ],
  [
    "gitlab.ciPipelineStatusesUpdated",
    `https://gitlab.test/group/project/-/commit/${sha.toUpperCase()}`,
    { projectFullPath: "group/project", sha },
  ],
] as const;

test("a target resolves to the params its event subscribes with", async () => {
  const { source } = await setup();
  const h = await connect({ sources: [source], harness: "claude" });
  try {
    for (const [index, [event, target, params]] of resolved.entries()) {
      const armed = await h.call("watch", {
        event,
        id: `target-${index}`,
        target,
        ...dropCode,
      });
      expect(armed.params).toEqual(params);
    }
  } finally {
    await h.close();
  }
});

test("a target that cannot arm the watch is rejected before subscribing", async () => {
  const cases = [
    {
      event: "gitlab.noteable.notes_changed",
      args: {
        target: "https://gitlab.com/group/project/-/merge_requests/32",
      },
      message: ["gitlab.com", "gitlab.test"],
    },
    {
      event: "gitlab.ciJobStatusUpdated",
      args: {
        target: "https://gitlab.test/group/project/-/merge_requests/32",
      },
      message: ["gitlab.ciJobStatusUpdated takes a job link", "not a merge request link"],
    },
    {
      event: "gitlab.ciPipelineStatusesUpdated",
      args: {
        target: `https://gitlab.test/group/project/-/commit/${"f".repeat(40)}`,
      },
      message: ["404", "repository/commits"],
    },
    {
      event: "gitlab.ciPipelineStatusesUpdated",
      args: { target: "group/private" },
      message: ["404", "/projects/group%2Fprivate"],
    },
    {
      event: "gitlab.noteable.notes_changed",
      args: { target: "file:///group/project/-/merge_requests/32" },
      message: ["must be an http or https link"],
    },
    {
      event: "gitlab.noteable.notes_changed",
      args: {
        target: "//gitlab.test/group/project/-/merge_requests/32",
      },
      message: ["must be an http or https link"],
    },
    {
      event: "gitlab.noteable.notes_changed",
      args: { target: "group/project #30" },
      message: ["not valid for gitlab.noteable.notes_changed"],
    },
    {
      event: "gitlab.noteable.notes_changed",
      args: { target: "group/project#" },
      message: ["needs an iid or sha"],
    },
    {
      event: "gitlab.mergeRequestMergeStatusUpdated",
      args: {},
      message: ["gitlab.mergeRequestMergeStatusUpdated needs a target", "group/project!123"],
    },
  ] as const;
  for (const item of cases) {
    const failure = await rejectionOf(item.event, item.args);
    expect(failure.code).toBe(-32602);
    for (const text of item.message) expect(failure.message).toContain(text);
  }
});

test("a target that GitLab cannot answer for is an internal error", async () => {
  const failure = await rejectionOf(
    "gitlab.noteable.notes_changed",
    { target: "https://gitlab.test/group/project/-/merge_requests/32" },
    new Unavailable({ message: "GitLab is restarting" }),
  );
  expect(failure.code).toBe(-32603);
  expect(failure.message).toContain("GitLab is restarting");
});
