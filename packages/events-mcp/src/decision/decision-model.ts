import { OpenCode } from "@opencode/client/effect";
import { Service as OpenCodeService } from "@opencode/client/service";
import { Generate } from "@opencode/schema/generate";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import { Failed } from "./failed.ts";

export { Failed } from "./failed.ts";

export const DecideInput = Schema.Struct({
  questions: Generate.DecisionRequest.fields.questions,
  input: Schema.optionalKey(Generate.DecisionRequest.fields.input),
});

type Input = typeof DecideInput.Type;

type DecisionModel = typeof Generate.DecisionRequest.fields.model.Type;

const defaultModel = Schema.decodeEffect(Generate.DecisionRequest.fields.model)({
  providerID: "opencode",
  id: "jev-1.13-free",
});

const configuredModel = Config.schema(
  Schema.fromJsonString(Generate.DecisionRequest.fields.model),
  "EVENTS_DECISIONS_MODEL",
);

export type Decide = (input: Input) => Effect.Effect<Schema.Json, Failed>;

const errorMessage = (error: Error): Effect.Effect<never, Failed> => {
  const { cause } = error;

  if (!HttpClientError.isHttpClientError(cause)) {
    const detail = cause instanceof Error ? cause.message : String(cause);

    return Effect.fail(
      Failed.make({
        message: cause === undefined || cause === null ? error.toString() : detail,
        cause: error,
      }),
    );
  }

  const { response } = cause;

  if (response === undefined) {
    return Effect.fail(Failed.make({ message: cause.message, cause: error }));
  }

  return response.text.pipe(
    Effect.orElseSucceed(() => ""),
    Effect.flatMap((body) =>
      Effect.fail(
        Failed.make({ message: `${cause.message}${body === "" ? "" : `: ${body}`}`, cause: error }),
      ),
    ),
  );
};

const makeDecisions = (
  model: DecisionModel,
  discover: typeof OpenCodeService.discover,
  http: HttpClient.HttpClient,
): Decide =>
  Effect.fn("DecisionModel.decide")(function* decide({ questions, input }: Input) {
    const endpoint = yield* Effect.tryPromise({
      try: () => discover(),
      catch: (cause) => Failed.make({ message: String(cause), cause }),
    });

    if (endpoint === undefined) {
      return yield* Failed.make({ message: "RequestFailed" });
    }

    const headers = OpenCodeService.headers(
      endpoint.auth === undefined
        ? { url: endpoint.url }
        : { url: endpoint.url, auth: endpoint.auth },
    );

    const auth = http.pipe(HttpClient.mapRequest(HttpClientRequest.setHeaders(headers ?? {})));

    const client = yield* OpenCode.make({ baseUrl: endpoint.url }).pipe(
      Effect.provideService(HttpClient.HttpClient, auth),
    );

    const result = yield* client.experimental.generate
      .decisions({ model, questions, input: input ?? [] })
      .pipe(Effect.catch(errorMessage));

    return yield* Schema.decodeUnknownEffect(Schema.Json)(result).pipe(
      Effect.mapError((cause) => Failed.make({ message: "InvalidOutput", cause })),
    );
  });

export interface Interface {
  readonly decide: Decide;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/decision/decision-model/Service",
) {}

export const layerWith = (options: {
  readonly model?: DecisionModel;
  readonly discover?: typeof OpenCodeService.discover;
}) =>
  Layer.effect(
    Service,
    Effect.gen(function* layer() {
      const fallback = yield* defaultModel;
      const model = options.model ?? (yield* configuredModel.pipe(Config.withDefault(fallback)));
      const http = yield* HttpClient.HttpClient;

      return Service.of({
        decide: makeDecisions(model, options.discover ?? OpenCodeService.discover, http),
      });
    }),
  ).pipe(Layer.provide(FetchHttpClient.layer));

export const layer = layerWith({});
