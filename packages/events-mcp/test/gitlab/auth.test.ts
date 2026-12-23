import { expect, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";

import { GitlabAuth } from "../../src/gitlab/auth.ts";

it.effect("the auth layer retries a failed token check and caches the success", () =>
  Effect.gen(function* retryTokenCheck() {
    let attempts = 0;

    const http = HttpClient.make((request) =>
      Effect.sync(() => {
        attempts += 1;

        return attempts === 1
          ? HttpClientResponse.fromWeb(request, new Response(null, { status: 503 }))
          : HttpClientResponse.fromWeb(request, Response.json({ id: 256, username: "tester" }));
      }),
    );

    const config = ConfigProvider.layer(
      ConfigProvider.fromUnknown({
        GITLAB_HOST: "gitlab.test",
        GITLAB_TOKEN: "test-token",
      }),
    );

    const context = yield* GitlabAuth.layer.pipe(
      Layer.provide(Layer.succeed(HttpClient.HttpClient, http)),
      Layer.provide(config),
      Layer.build,
    );

    const identity = Context.get(context, GitlabAuth.Service);
    expect(attempts).toBe(0);
    const failure = yield* Effect.flip(identity.identity);
    expect(failure._tag).toBe("Source.Unavailable");
    const first = yield* identity.identity;
    expect(first.username).toBe("tester");
    const second = yield* identity.identity;
    expect(second.username).toBe("tester");
    expect(attempts).toBe(2);
  }),
);
