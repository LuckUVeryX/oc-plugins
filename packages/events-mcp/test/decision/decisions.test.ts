import { it } from "@effect/vitest";
import { Generate } from "@opencode/schema/generate";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { expect } from "vitest";

import { DecideInput, Service, layerWith } from "../../src/decision/decision-model.ts";
import { scopedConnection } from "../support.ts";

const questions: (typeof DecideInput.Type)["questions"] = [
  { type: "predicate", name: "p", instructions: "test", criteria: { true: "yes" } },
  { type: "choice", name: "c", instructions: "test", choices: [{ value: true }] },
  { type: "score", name: "s", instructions: "test", levels: [{ label: "high" }] },
];

const testModel = Schema.decodeEffect(Generate.DecisionRequest.fields.model)({
  providerID: "fake",
  id: "test",
  variant: "v",
});

const answer = {
  answers: [
    { type: "error", name: "p", reason: "fixture" },
    {
      type: "choice",
      name: "c",
      choice: true,
      probabilities: [{ value: true, probability: 1 }],
      confidence: 1,
    },
    {
      type: "score",
      name: "s",
      score: 0,
      probabilities: [{ value: 0, label: "high", probability: 1 }],
      confidence: 1,
    },
    { type: "predicate", name: "extra", probability: 0.5 },
  ],
  tokens: { input: 3, output: 1 },
  native: { fixture: true },
};

it.live("decide sends its input and surfaces model failures through the code and the tool", () =>
  Effect.gen(function* decisions() {
    const model = yield* testModel;
    const bodies: unknown[] = [];
    let fail = false;

    const http = yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.serve({
          hostname: "127.0.0.1",
          port: 0,
          fetch(request) {
            return request.json().then((body) => {
              bodies.push(body);

              if (fail) {
                return new Response("provider down", { status: 503 });
              }

              return Response.json({ data: answer });
            });
          },
        }),
      ),
      (server) => Effect.promise(() => server.stop(true)),
    );

    const services = yield* Layer.build(
      layerWith({
        model,
        discover: () =>
          Promise.resolve({
            url: http.url.toString(),
            auth: undefined,
          }),
      }),
    );

    const { decide } = Context.get(services, Service);

    const context = [{ type: "text" as const, text: "I am Pat." }];

    const args = yield* Schema.encodeEffect(Schema.fromJsonString(DecideInput))({
      questions,
      input: context,
    });

    const h = yield* scopedConnection({ decide, harness: "claude" });
    yield* h.watch(
      "model",
      `const result = await tools.events.decide(${args}); return result.answers[1].name`,
    );
    h.publish({ eventId: "first", payload: {} });
    expect((yield* h.nextWake).content).toBe("c");
    expect(bodies).toEqual([{ model, questions, input: context }]);
    fail = true;
    h.publish({ eventId: "model-event", payload: {} });
    yield* h.nextWake;
    expect(h.channel).toHaveLength(2);
    expect(h.channel[1]?.content).toContain("code failed on model-event:");
    expect(h.channel[1]?.content).toContain("provider down");

    fail = false;
    const opencode = yield* scopedConnection({ decide });

    const response = yield* opencode.call("decide", { questions, input: context });

    expect(response).toMatchObject({
      answers: answer.answers,
    });
    fail = true;
    const failed = yield* opencode.callRaw("decide", { questions });
    expect(failed.isError).toBe(true);
    expect(failed.text).toContain("provider down");
  }),
);
