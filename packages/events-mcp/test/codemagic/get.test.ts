import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import { makeClient } from "../../src/codemagic/client.ts";
import { makeGetTool } from "../../src/codemagic/tools.ts";

it.effect("codemagic_get cannot leave /api/v3 with the token", () =>
  Effect.gen(function* checkPaths() {
    const urls: string[] = [];

    const http = HttpClient.make((request, url) => {
      urls.push(url.toString());

      return Effect.succeed(HttpClientResponse.fromWeb(request, Response.json({ data: [] })));
    });

    const tool = makeGetTool(makeClient({ token: "test", http }));

    for (const path of ["/../x", "//evil.test", "/\\evil.test", "/%2e%2e/x", "/.\t./x", "/x?y=1"]) {
      yield* tool.run({ path }).pipe(Effect.flip);
    }

    expect(urls).toEqual([]);
    yield* tool.run({ path: "/builds/1/actions", query: { page: 2 } });
    expect(urls).toEqual(["https://codemagic.io/api/v3/builds/1/actions?page=2"]);
  }),
);
