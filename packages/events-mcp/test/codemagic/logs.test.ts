import { expect, it } from "@effect/vitest";
import * as Array from "effect/Array";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as String from "effect/String";

import { makeClient } from "../../src/codemagic/client.ts";
import { makeLogsTool } from "../../src/codemagic/tools.ts";

const buildId = "0000000000000000000000b1";

const stepId = "0000000000000000000000c1";

const readLog = (logs: Readonly<Record<string, string>>, ran = true) => {
  const api = "https://api.codemagic.io";
  const step = { _id: stepId, name: "Build", status: ran ? "failed" : null };

  const subactions = ran
    ? [
        { logUrl: `${api}/builds/${buildId}/step/s1` },
        { logUrl: `${api}/builds/${buildId}/step/s2` },
      ]
    : [];

  const http = HttpClient.make((request) => {
    const log = logs[Array.lastNonEmpty(String.split(request.url, "/"))];

    const response = String.endsWith(`/builds/${buildId}`)(request.url)
      ? Response.json({
          build: {
            artefacts: [],
            finishedAt: "2026-01-01T00:00:00Z",
            buildActions: [{ ...step, logUrl: null, subactions }],
          },
        })
      : new Response(log ?? "{}", { status: log === undefined ? 404 : 200 });

    return Effect.succeed(HttpClientResponse.fromWeb(request, response));
  });

  return makeLogsTool(makeClient({ token: "test", http })).run({ buildId, stepId });
};

it.effect("codemagic_logs joins a script step's subactions and keeps the end", () =>
  Effect.gen(function* joinLogs() {
    const result = yield* readLog({ s1: String.repeat(60_000)("x"), s2: "the error" });
    expect(result).toHaveProperty("log", expect.stringMatching(/x\nthe error$/u));
    expect(result).toMatchObject({
      complete: true,
      truncated: true,
    });
  }),
);

it.effect("codemagic_logs does not call a partly missing log complete", () =>
  Effect.gen(function* missingLog() {
    const result = yield* readLog({ s1: "first" });

    expect(result).toMatchObject({ complete: false, log: "first" });
  }),
);

it.effect("codemagic_logs is complete for a step that never ran in an ended build", () =>
  Effect.gen(function* skippedStep() {
    const result = yield* readLog({}, false);

    expect(result).toMatchObject({ complete: true, log: "" });
  }),
);
