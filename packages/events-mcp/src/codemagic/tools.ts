import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

import { ToolError } from "../source/contract.ts";
import type { Tool as SourceTool } from "../source/contract.ts";
import * as Tool from "../source/tool.ts";
import type * as CodemagicClient from "./client.ts";

const { forEach } = Effect;

const Id = Schema.String.check(Schema.isPattern(/^[0-9a-f]{24}$/u));

const fail = (message: string) => Effect.fail(ToolError.make({ message }));

const toToolError = Effect.mapError((cause: { readonly message: string }) =>
  ToolError.make({ message: cause.message, cause: Redacted.make(cause) }),
);

export const makeGetTool = (client: CodemagicClient.Interface): SourceTool =>
  Tool.makeTool({
    description:
      "Read Codemagic REST data with the token's permissions, for example /builds/<buildId>/actions to find a failed step. path starts with /, stays under /api/v3, and carries no query string or percent escapes. Pass parameters in query. Returns the JSON body.",
    input: Tool.GetInput,
    run: Effect.fnUntraced(function* get(input) {
      const path = yield* Schema.decodeEffect(Tool.RestPath)(input.path).pipe(
        Effect.mapError((cause) =>
          ToolError.make({ cause, message: "Invalid Codemagic GET path" }),
        ),
      );

      const found = yield* client.read(path, input.query);

      if (Option.isNone(found)) {
        return yield* fail(`${path} does not exist, or CODEMAGIC_TOKEN cannot read it`);
      }

      return found.value;
    }, toToolError),
  });

const Started = Schema.Struct({ data: Schema.Struct({ id: Schema.String }) });

const BuildRef = Schema.Union([
  Schema.Struct({ branch: Schema.NonEmptyString, tag: Schema.optionalKey(Schema.Never) }),
  Schema.Struct({ tag: Schema.NonEmptyString, branch: Schema.optionalKey(Schema.Never) }),
]);

export const makeStartTool = (client: CodemagicClient.Interface): SourceTool =>
  Tool.makeTool({
    description:
      "Start a Codemagic build. Pass exactly one of branch and tag. Returns the buildId once Codemagic accepts the request. After an error that leaves the outcome unclear, check the app's builds before trying again.",
    input: Schema.Struct({
      appId: Id,
      workflowId: Schema.NonEmptyString,
      branch: Schema.optionalKey(Schema.NonEmptyString),
      tag: Schema.optionalKey(Schema.NonEmptyString),
      labels: Schema.NonEmptyString.pipe(Schema.Array, Schema.optionalKey),
    }).pipe(Schema.refine(Schema.is(BuildRef), { message: "Pass exactly one of branch and tag" })),
    run: Effect.fnUntraced(function* start({ appId, workflowId, ...rest }) {
      const response = yield* client.send(
        {
          method: "POST",
          url: `https://codemagic.io/api/v3/apps/${appId}/builds`,
          body: { workflow_id: workflowId, ...rest },
        },
        "the build start",
      );

      if (response.status !== 202) {
        return yield* fail(`App ${appId} does not exist, or CODEMAGIC_TOKEN cannot build it`);
      }

      const { data } = yield* response.json.pipe(
        Effect.flatMap(Schema.decodeUnknownEffect(Started)),
      );

      return { buildId: data.id };
    }, toToolError),
  });

export const makeCancelTool = (client: CodemagicClient.Interface): SourceTool =>
  Tool.makeTool({
    description: "Cancel a Codemagic build. canceled is false when the build had already ended.",
    input: Schema.Struct({ buildId: Id }),
    run: Effect.fnUntraced(function* cancel({ buildId }) {
      const { status } = yield* client.send(
        { method: "POST", url: `https://codemagic.io/api/v3/builds/${buildId}/cancel` },
        `the cancel of build ${buildId}`,
      );

      if (status !== 204 && status !== 409) {
        return yield* fail(`Build ${buildId} does not exist, or CODEMAGIC_TOKEN cannot cancel it`);
      }

      return { buildId, canceled: status === 204 };
    }, toToolError),
  });

const LEGACY = "https://api.codemagic.io";

const OptionalText = Schema.String.pipe(Schema.NullOr, Schema.optionalKey);

const LegacyBuild = Schema.Struct({
  build: Schema.Struct({
    finishedAt: OptionalText,
    artefacts: Schema.Array(Schema.Struct({ name: Schema.String, url: Schema.String })),
    buildActions: Schema.Array(
      Schema.Struct({
        _id: Schema.String,
        name: Schema.String,
        status: OptionalText,
        logUrl: OptionalText,
        subactions: Schema.Struct({ logUrl: OptionalText }).pipe(
          Schema.Array,
          Schema.NullOr,
          Schema.optionalKey,
        ),
      }),
    ),
  }),
});

const readLegacyBuild = Effect.fnUntraced(function* loadLegacyBuild(
  client: CodemagicClient.Interface,
  buildId: string,
) {
  const response = yield* client.send(
    { method: "GET", url: `${LEGACY}/builds/${buildId}` },
    `build ${buildId}`,
  );

  if (response.status !== 200) {
    return yield* fail(`Build ${buildId} does not exist, or CODEMAGIC_TOKEN cannot read it`);
  }

  return (yield* response.json.pipe(Effect.flatMap(Schema.decodeUnknownEffect(LegacyBuild)))).build;
});

const MAX_LOG_CHARACTERS = 50_000;

export const makeLogsTool = (client: CodemagicClient.Interface): SourceTool =>
  Tool.makeTool({
    description:
      "Read the output of one Codemagic build step. Find stepId with codemagic_get at /builds/<buildId>/actions. Returns the end of the log, up to 50,000 characters. complete is false while the step runs or when part of its log is missing. Check the text for secrets before sharing it.",
    input: Schema.Struct({ buildId: Id, stepId: Id }),
    run: Effect.fnUntraced(function* logs({ buildId, stepId }) {
      const build = yield* readLegacyBuild(client, buildId);

      const found = pipe(
        build.buildActions,
        Array.findFirst((action) => action._id === stepId),
      );

      if (Option.isNone(found)) {
        return yield* fail(`Build ${buildId} has no step ${stepId}`);
      }

      const step = found.value;

      const urls = pipe(
        [step, ...(step.subactions ?? [])],
        Array.map(({ logUrl }) => logUrl),
        Array.filter(Predicate.isNotNullish),
      );

      const requests = pipe(
        urls,
        Array.map((url) => {
          const id = Array.lastNonEmpty(String.split(url, "/"));

          return client.send(
            { method: "GET", url: `${LEGACY}/builds/${buildId}/step/${encodeURIComponent(id)}` },
            `the log of step ${stepId}`,
          );
        }),
      );

      const responses = yield* Effect.all(requests, { concurrency: 1 });

      const ended = Predicate.isNotNullish(step.status ?? build.finishedAt);

      const ready = pipe(
        responses,
        Array.filter(({ status }) => status === 200),
        Array.map(({ text }) => text),
      );

      const parts = yield* Effect.all(ready, { concurrency: 1 });
      const log = Array.join(parts, "\n");

      return {
        step: step.name,
        complete: ended && ready.length === urls.length,
        log: String.slice(-MAX_LOG_CHARACTERS)(log),
        truncated: log.length > MAX_LOG_CHARACTERS,
      };
    }, toToolError),
  });

const PublicUrl = Schema.Struct({ url: Schema.String });

const PUBLIC_URL_SECONDS = 3 * 24 * 60 * 60;

export const makeArtifactsTool = (client: CodemagicClient.Interface): SourceTool =>
  Tool.makeTool({
    description:
      "Create a public download link for each artifact of a Codemagic build. Anyone with a link can download the artifact for three days.",
    input: Schema.Struct({ buildId: Id }),
    run: Effect.fnUntraced(function* artifacts({ buildId }) {
      const build = yield* readLegacyBuild(client, buildId);
      const expiresAt = Math.floor((yield* Clock.currentTimeMillis) / 1000) + PUBLIC_URL_SECONDS;

      return yield* pipe(
        build.artefacts,
        forEach(
          Effect.fnUntraced(function* publish(artifact) {
            if (!String.startsWith(`${LEGACY}/artifacts/`)(artifact.url)) {
              return yield* fail(`Unexpected artifact URL for ${artifact.name}`);
            }

            const response = yield* client.send(
              { method: "POST", url: `${artifact.url}/public-url`, body: { expiresAt } },
              `the public link for ${artifact.name}`,
            );

            const { url } = yield* response.json.pipe(
              Effect.flatMap(Schema.decodeUnknownEffect(PublicUrl)),
            );

            return { name: artifact.name, url };
          }),
          { concurrency: 1 },
        ),
      );
    }, toToolError),
  });

export const tools = (client: CodemagicClient.Interface) => ({
  get: makeGetTool(client),
  start: makeStartTool(client),
  cancel: makeCancelTool(client),
  logs: makeLogsTool(client),
  artifacts: makeArtifactsTool(client),
});
