import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Record from "effect/Record";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";

import { Rejected, ToolError, Unavailable } from "../source/contract.ts";
import type { SourceError, Tool } from "../source/contract.ts";
import * as Tools from "../source/tool.ts";
import { GitlabAuth } from "./auth.ts";
import type { GitlabIdentity } from "./token.ts";

export interface Interface {
  readonly get: (input: Tools.GetInput) => Effect.Effect<Schema.Json, SourceError>;
}

export class Service extends Context.Service<Service, Interface>()(
  "@luckuveryx/events-mcp/gitlab/client/Service",
) {}

interface GitlabClientOptions {
  readonly host: string;
  readonly identity: Effect.Effect<GitlabIdentity, SourceError>;
  readonly http?: HttpClient.HttpClient | undefined;
}

const ErrorBody = Schema.Union([
  Schema.Struct({ message: Schema.String }),
  Schema.Struct({ error: Schema.String }),
]);

const invalidPath = (reason: string): SourceError =>
  Rejected.make({ message: `Invalid GitLab REST path. ${reason}` });

const decodeError = Schema.decodeOption(Schema.fromJsonString(ErrorBody));

const errorBody = (body: string): string => {
  const trimmed = Str.trim(body);

  return Option.match(decodeError(trimmed), {
    onNone: () => Str.slice(0, 300)(trimmed),
    onSome: (value) => ("message" in value ? value.message : value.error),
  });
};

const statusError = (status: number, label: string, body: string): SourceError => {
  const detail = errorBody(body);
  const message = `GitLab HTTP ${status} on ${label}${detail === "" ? "" : `: ${detail}`}`;

  return status === 408 || status === 429 || status >= 500
    ? Unavailable.make({ message })
    : Rejected.make({ message });
};

const jsonBody = (response: HttpClientResponse.HttpClientResponse, label: string) =>
  response.json.pipe(
    Effect.mapError((cause) =>
      Unavailable.make({ cause, message: `Could not read the GitLab response from ${label}` }),
    ),

    Effect.flatMap((value) =>
      Schema.decodeEffect(Schema.Json)(value).pipe(
        Effect.mapError((cause) =>
          Unavailable.make({ cause, message: `GitLab returned invalid JSON from ${label}` }),
        ),
      ),
    ),
  );

const fetchClient = Layer.build(FetchHttpClient.layer).pipe(
  Effect.map(Context.get(HttpClient.HttpClient)),
  Effect.scoped,
);

export const makeGitlabClient = (options: GitlabClientOptions): Effect.Effect<Interface> =>
  Effect.gen(function* createClient() {
    const base = new URL(`https://${options.host}`);

    const http = options.http ?? (yield* fetchClient);

    const get = Effect.fn("GitlabClient.get")(function* get(input: Tools.GetInput) {
      const path = yield* Schema.decodeEffect(Tools.GitlabPath)(input.path).pipe(
        Effect.mapError(() =>
          invalidPath(
            "Use a path relative to /api/v4, such as /projects/group%2Fproject/pipelines, without .., //, a query string or a fragment.",
          ),
        ),
      );

      const url = new URL(`/api/v4${path}`, base);

      for (const [key, value] of Record.toEntries(input.query ?? {})) {
        url.searchParams.set(key, String(value));
      }

      if (url.origin !== base.origin || !Str.startsWith("/api/v4/")(url.pathname)) {
        return yield* invalidPath(
          `It must stay under https://${options.host}/api/v4, without .., //, a query string or a fragment.`,
        );
      }

      const identity = yield* options.identity;

      const request = HttpClientRequest.get(url.toString()).pipe(
        HttpClientRequest.bearerToken(Redacted.value(identity.token)),
        HttpClientRequest.acceptJson,
      );

      const response = yield* http.execute(request).pipe(
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
        Effect.mapError((cause) =>
          Unavailable.make({ cause, message: `Could not reach GitLab on ${path}` }),
        ),
      );

      if (response.status < 200 || response.status >= 300) {
        const body = yield* response.text.pipe(Effect.orElseSucceed(() => ""));

        return yield* statusError(response.status, path, body);
      }

      if (
        /^(?:application\/json|[^;]+\+json)(?:\s*;|$)/iu.test(
          response.headers["content-type"] ?? "",
        )
      ) {
        return yield* jsonBody(response, path);
      }

      return yield* response.text.pipe(
        Effect.mapError((cause) =>
          Unavailable.make({ cause, message: `Could not read the GitLab response from ${path}` }),
        ),
      );
    });

    return { get };
  });

export const layer = Layer.effect(
  Service,
  Effect.gen(function* layer() {
    const identity = yield* GitlabAuth.Service;

    return yield* makeGitlabClient(identity);
  }),
);

export const makeGetTool = (client: Interface): Tool =>
  Tools.makeTool({
    description:
      "Read GitLab REST data with the token's permissions, for example to find the database id behind a merge request or to read notes before arming a watch, or from inside its code. path starts with /, stays under /api/v4, and carries no query string. Pass parameters in query. Percent-encode a project path as /projects/group%2Fproject. Returns validated JSON for JSON responses and text for other responses. Job logs and raw files return text that watch code can slice.",
    input: Tools.GetInput,
    run: (input) =>
      client
        .get(input)
        .pipe(Effect.mapError((cause) => ToolError.make({ cause, message: cause.message }))),
  });

export const GitlabClient = { Service, layer, makeGitlabClient, makeGetTool };
