import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

import { Rejected, Secret, Unavailable } from "../source/contract.ts";
import type { SourceError } from "../source/contract.ts";
import type { GetInput, RestPath } from "../source/tool.ts";

export const token = Config.schema(Secret, "CODEMAGIC_TOKEN").pipe(Effect.map(Redacted.value));

type Request =
  | { readonly method: "GET"; readonly url: string; readonly query?: GetInput["query"] }
  | { readonly method: "POST"; readonly url: string; readonly body?: Schema.JsonObject };

interface Response {
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
  readonly json: Effect.Effect<unknown, { readonly message: string }>;
  readonly text: Effect.Effect<string, { readonly message: string }>;
}

export interface Interface {
  readonly send: (request: Request, label: string) => Effect.Effect<Response, SourceError>;

  readonly read: (
    path: typeof RestPath.Type,
    query?: GetInput["query"],
  ) => Effect.Effect<Option.Option<Schema.JsonObject>, SourceError>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/codemagic/client/Service",
) {}

const toRequest = (request: Request) => {
  if (request.method === "GET") {
    return HttpClientRequest.get(request.url, { urlParams: request.query ?? {} });
  }

  const post = HttpClientRequest.post(request.url);

  return request.body === undefined ? post : HttpClientRequest.bodyJsonUnsafe(post, request.body);
};

interface Transport {
  readonly execute: (
    request: ReturnType<typeof toRequest>,
  ) => Effect.Effect<Response, { readonly message: string }>;
}

export const makeClient = (options: {
  readonly token: string;
  readonly http: Transport;
}): Interface => {
  const send = Effect.fnUntraced(function* send(request: Request, label: string) {
    const response = yield* options.http
      .execute(HttpClientRequest.setHeader(toRequest(request), "x-auth-token", options.token))
      .pipe(
        Effect.mapError((cause) =>
          Unavailable.make({
            message: `Could not reach Codemagic for ${label}`,
            cause: Redacted.make(cause),
          }),
        ),
      );

    const { status } = response;

    if ((status >= 200 && status < 300) || status === 404 || status === 409) {
      return response;
    }

    const body = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
    const message = `Codemagic HTTP ${status} on ${label}: ${String.slice(0, 300)(body)}`;

    if (status === 401) {
      return yield* Rejected.make({ message: `${message}. Check CODEMAGIC_TOKEN.` });
    }

    if (status === 408 || status === 429 || status >= 500) {
      return yield* Unavailable.make({ message });
    }

    return yield* Rejected.make({ message });
  });

  const read = Effect.fn("CodemagicClient.read")(function* read(
    path: typeof RestPath.Type,
    query: GetInput["query"] = {},
  ) {
    const url = `https://codemagic.io/api/v3${path}`;
    const response = yield* send({ method: "GET", url, query }, path);

    if (
      response.status === 404 ||
      !String.includes("json")(response.headers["content-type"] ?? "")
    ) {
      return Option.none();
    }

    return yield* response.json.pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(Schema.JsonObject)),
      Effect.mapBoth({
        onSuccess: Option.some,
        onFailure: (cause) =>
          Unavailable.make({
            message: `Codemagic returned an unexpected response for ${path}`,
            cause: Redacted.make(cause),
          }),
      }),
    );
  });

  return { send, read };
};

export const layer = (credential: string) =>
  Layer.effect(
    Service,
    HttpClient.HttpClient.pipe(
      Effect.map((http) => Service.of(makeClient({ token: credential, http }))),
    ),
  ).pipe(
    Layer.provide(
      FetchHttpClient.layer.pipe(
        Layer.provide(Layer.succeed(FetchHttpClient.RequestInit, { redirect: "manual" })),
      ),
    ),
  );

export const CodemagicClient = { Service, token, layer };
