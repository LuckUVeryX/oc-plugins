import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import { makeClient } from "../../src/codemagic/client.ts";
import { makeArtifactsTool, makeCancelTool, makeStartTool } from "../../src/codemagic/tools.ts";

const id = "0000000000000000000000a1";

const fake = (respond: () => Response) => {
  const urls: string[] = [];

  const http = HttpClient.make((request) => {
    urls.push(request.url);

    return Effect.succeed(HttpClientResponse.fromWeb(request, respond()));
  });

  return { urls, client: makeClient({ token: "test", http }) };
};

it.effect("codemagic_start sends no request with both refs or neither", () =>
  Effect.gen(function* rejectRefs() {
    const { urls, client } = fake(() => new Response(null, { status: 400 }));
    const start = makeStartTool(client);

    for (const ref of [{}, { branch: "main", tag: "v1" }]) {
      const error = yield* start.run({ appId: id, workflowId: "review", ...ref }).pipe(Effect.flip);

      expect(error.message).toContain("exactly one of branch and tag");
    }

    expect(urls).toEqual([]);
  }),
);

it.effect("codemagic_start sends the request once when Codemagic fails", () =>
  Effect.gen(function* startOnce() {
    const { urls, client } = fake(() => new Response("busy", { status: 503 }));
    yield* makeStartTool(client)
      .run({ appId: id, workflowId: "review", branch: "main" })
      .pipe(Effect.flip);
    expect(urls).toHaveLength(1);
  }),
);

const cancel = (status: number) =>
  makeCancelTool(fake(() => new Response(null, { status })).client)
    .run({ buildId: id })
    .pipe(Effect.orElseSucceed(() => "failed"));

it.effect("codemagic_cancel reports only a 204 as canceled", () =>
  Effect.gen(function* checkCancel() {
    const canceled = yield* cancel(204);

    expect(canceled).toEqual({ buildId: id, canceled: true });
    const conflict = yield* cancel(409);

    expect(conflict).toEqual({ buildId: id, canceled: false });

    const html = yield* cancel(200);

    expect(html).toBe("failed");
  }),
);

it.effect("codemagic_artifacts never sends the token to another host", () =>
  Effect.gen(function* checkArtifacts() {
    const artefacts = [{ name: "app.apk", url: "https://api.codemagic.io.evil.test/artifacts/1" }];
    const { urls, client } = fake(() => Response.json({ build: { buildActions: [], artefacts } }));
    yield* makeArtifactsTool(client).run({ buildId: id }).pipe(Effect.flip);
    expect(urls).toEqual([`https://api.codemagic.io/builds/${id}`]);
  }),
);
