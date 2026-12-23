import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Redacted from "effect/Redacted";

import { makeGetTool, makeGitlabClient } from "../../src/gitlab/client.ts";
import type { GitlabIdentity } from "../../src/gitlab/token.ts";
import { SourceName } from "../../src/source/contract.ts";
import { scopedConnection } from "../support.ts";

const identity: GitlabIdentity = {
  token: Redacted.make("test-token"),
  userId: 256,
  username: "tester",
};

const makeHttp = (respond: () => Response) => {
  const urls: string[] = [];

  const http = HttpClient.make((request) => {
    urls.push(request.url);

    return Effect.succeed(HttpClientResponse.fromWeb(request, respond()));
  });

  return { http, urls };
};

const clientWith = (http: HttpClient.HttpClient) =>
  makeGitlabClient({ host: "gitlab.test", identity: Effect.succeed(identity), http });

it.effect("the REST client keeps a percent-encoded project path under /api/v4", () =>
  Effect.gen(function* encodedPath() {
    const fake = makeHttp(() => Response.json({ id: 599 }));
    const client = yield* clientWith(fake.http);
    yield* client.get({ path: "/projects/group%2Fproject", query: { simple: true } });
    expect(fake.urls).toEqual(["https://gitlab.test/api/v4/projects/group%2Fproject?simple=true"]);
  }),
);

it.effect("the REST client rejects a percent-encoded path traversal", () =>
  Effect.gen(function* pathTraversal() {
    const fake = makeHttp(() => Response.json({ id: 1 }));
    const client = yield* clientWith(fake.http);

    const error = yield* client.get({ path: "/projects/%2e%2e/%2e%2e/admin" }).pipe(Effect.flip);

    expect(error._tag).toBe("Source.Rejected");
    expect(error.message).toContain("/api/v4");
    expect(fake.urls).toEqual([]);
  }),
);

it.effect("the REST client treats a redirect as an error rather than following it", () =>
  Effect.gen(function* redirect() {
    const fake = makeHttp(
      () => new Response(null, { status: 302, headers: { location: "https://evil.test/" } }),
    );

    const client = yield* clientWith(fake.http);
    const error = yield* client.get({ path: "/user" }).pipe(Effect.flip);
    expect(error._tag).toBe("Source.Rejected");
    expect(error.message).toContain("HTTP 302");
    expect(fake.urls).toEqual(["https://gitlab.test/api/v4/user"]);
  }),
);

it.effect("the REST client returns text and parses JSON according to content type", () =>
  Effect.gen(function* contentType() {
    const text = yield* clientWith(
      makeHttp(() => new Response('{"id":1}', { headers: { "content-type": "text/plain" } })).http,
    );

    const json = yield* clientWith(makeHttp(() => Response.json({ id: 1 })).http);
    const textBody = yield* text.get({ path: "/text" });
    expect(textBody).toBe('{"id":1}');
    const jsonBody = yield* json.get({ path: "/json" });
    expect(jsonBody).toEqual({ id: 1 });
  }),
);

it.live("gitlab_get reports an HTTP body that is not valid JSON", () =>
  Effect.gen(function* invalidJson() {
    const fake = makeHttp(
      () =>
        new Response('{"value":1e400}', {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
    );

    const client = yield* clientWith(fake.http);

    const h = yield* scopedConnection({
      sources: [
        {
          name: SourceName.make("gitlab"),
          tools: { get: makeGetTool(client) },
          events: [],
        },
      ],
    });

    const result = yield* h.callRaw("gitlab_get", { path: "/test" });
    expect(result.isError).toBe(true);
    expect(result.text).toContain("GitLab returned invalid JSON from /test");
  }),
);
