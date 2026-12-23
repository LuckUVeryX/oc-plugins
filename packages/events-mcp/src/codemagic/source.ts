import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SchemaGetter from "effect/SchemaGetter";
import * as Stream from "effect/Stream";

import { Rejected, SourceName, Unavailable } from "../source/contract.ts";
import type { Event, EventType, Source } from "../source/contract.ts";
import { RestPath } from "../source/tool.ts";
import * as CodemagicClient from "./client.ts";
import * as CodemagicSocket from "./socket.ts";
import { tools } from "./tools.ts";

const buildLink =
  /^https:\/\/codemagic\.io\/(?:app\/[0-9a-f]{24}\/)?build\/(?<buildId>[0-9a-f]{24})\/?(?:[?#].*)?$/u;

const appLink = /^https:\/\/codemagic\.io\/app\/(?<appId>[0-9a-f]{24})\/?(?:[?#].*)?$/u;

const targetDescription =
  "A build link such as https://codemagic.io/app/<appId>/build/<buildId>, or an app link such as https://codemagic.io/app/<appId> for every build in the app.";

const Params = Schema.Union([
  Schema.Struct({ buildId: CodemagicSocket.Id, appId: Schema.optionalKey(Schema.Never) }),
  Schema.Struct({ appId: CodemagicSocket.Id, buildId: Schema.optionalKey(Schema.Never) }),
]);

const decodeParams = Schema.decodeUnknownEffect(Params);

const TargetLink = Schema.String.pipe(
  Schema.decodeTo(Schema.Unknown, {
    decode: SchemaGetter.transform((link) => (buildLink.exec(link) ?? appLink.exec(link))?.groups),
    encode: SchemaGetter.forbiddenEncoding,
  }),
  Schema.decodeTo(Params),
);

const extraFields = Schema.Record(Schema.String, Schema.Json);

const Build = Schema.Struct({ id: CodemagicSocket.Id });

const decodeBuild = Schema.decodeUnknownEffect(Schema.StructWithRest(Build, [extraFields]));

const decodeCurrentBuild = Schema.decodeUnknownEffect(
  Schema.StructWithRest(Schema.Struct({ ...Build.fields, status: Schema.NonEmptyString }), [
    extraFields,
  ]),
);

type Trigger =
  | { readonly kind: "connect"; readonly buildId: string }
  | { readonly kind: "change"; readonly buildId: string; readonly status: string };

const payload = {
  type: "object",
  properties: {
    id: { type: "string" },
    app_id: { type: "string" },
    status: { type: "string" },
    branch: { type: ["string", "null"] },
    tag: { type: ["string", "null"] },
    commit: { type: ["object", "null"], description: "hash, message, url, author" },
    pull_request: {
      type: ["object", "null"],
      description: "number, source_branch, destination_branch",
    },
    workflow: { type: "object", description: "id, name, source" },
    artifacts: {
      type: "array",
      description:
        "name, size_in_bytes, short_lived_download_url. Anyone with the URL can download.",
    },
    labels: { type: "array", items: { type: "string" } },
    created_at: { type: "string" },
    started_at: { type: ["string", "null"] },
    finished_at: { type: ["string", "null"] },
  },
};

const retry = {
  schedule: Schedule.exponential("500 millis").pipe(Schedule.jittered, Schedule.upTo({ times: 5 })),
  while: Predicate.isTagged("Source.Unavailable"),
};

const unreadable = (buildId: string) =>
  Effect.fail(Unavailable.make({ message: `Codemagic does not return build ${buildId}` }));

const readBuild = (client: CodemagicClient.Interface, trigger: Trigger) =>
  client.read(RestPath.make(`/builds/${trigger.buildId}`)).pipe(
    Effect.flatMap(Effect.fromOption),
    Effect.flatMap((body) =>
      trigger.kind === "connect"
        ? decodeCurrentBuild(body["data"])
        : decodeBuild(body["data"]).pipe(
            Effect.map((data) => ({ ...data, status: trigger.status })),
          ),
    ),
    Effect.catchTags({
      NoSuchElementError: () => unreadable(trigger.buildId),
      SchemaError: () => unreadable(trigger.buildId),
    }),
    Effect.retry(retry),
  );

const buildStatusUpdated = (
  client: CodemagicClient.Interface,
  socket: CodemagicSocket.Interface,
): EventType => ({
  name: "buildStatusUpdated",
  description:
    "A build's status changes. In progress: initializing, queued, waiting, preparing, fetching, testing, building, publishing, finishing. Ended: finished, failed, canceled, timeout, skipped. The first watch on a build link also gets the current status.",
  payload,
  target: {
    description: targetDescription,
    resolve: Effect.fnUntraced(function* resolve(target) {
      const params = yield* Schema.decodeEffect(TargetLink)(target).pipe(
        Effect.mapError((cause) =>
          Rejected.make({
            cause,
            message: `Target "${target}" is not valid. ${targetDescription}`,
          }),
        ),
      );

      const found = yield* client.read(
        RestPath.make(
          "buildId" in params ? `/builds/${params.buildId}` : `/apps/${params.appId}/workflows`,
        ),
      );

      if (Option.isNone(found)) {
        return yield* Rejected.make({
          message: `Target "${target}" does not exist, or CODEMAGIC_TOKEN cannot read it.`,
        });
      }

      return params;
    }),
  },
  subscribe: Effect.fnUntraced(function* subscribe(params) {
    const target = yield* decodeParams(params).pipe(
      Effect.mapError((cause) => Rejected.make({ message: targetDescription, cause })),
    );

    const { updates, health } = yield* socket.subscribe;
    const sent = new Map<string, string>();

    const toEvent = Effect.fnUntraced(function* toEvent(change: Trigger) {
      if (change.kind === "change" && sent.get(change.buildId) === change.status) {
        return Result.failVoid;
      }

      const build = yield* readBuild(client, change);

      if (sent.get(change.buildId) === build.status) {
        return Result.failVoid;
      }

      sent.set(change.buildId, build.status);

      return Result.succeed<Event>({ payload: build });
    });

    const changes = updates.pipe(
      Stream.filter((update) =>
        "buildId" in target ? update.buildId === target.buildId : update.appId === target.appId,
      ),
      Stream.map(({ buildId, status }): Trigger => ({ kind: "change", buildId, status })),
    );

    if (target.buildId !== undefined) {
      const { buildId } = target;

      const connects = health.pipe(
        Stream.filter(Predicate.isTagged("Live")),
        Stream.map((): Trigger => ({ kind: "connect", buildId })),
      );

      return {
        events: Stream.merge(changes, connects).pipe(Stream.filterMapEffect(toEvent)),
        health,
      };
    }

    return {
      events: changes.pipe(
        Stream.filterMapEffect((change) =>
          toEvent(change).pipe(
            Effect.catchTag("Source.Unavailable", (unavailable) =>
              Effect.logWarning(`Skipping a Codemagic update: ${unavailable.message}`).pipe(
                Effect.as(Result.failVoid),
              ),
            ),
          ),
        ),
      ),
      health,
    };
  }),
});

export const source: Effect.Effect<
  Source,
  never,
  CodemagicClient.Service | CodemagicSocket.Service
> = Effect.gen(function* loadSource() {
  const client = yield* CodemagicClient.Service;
  const socket = yield* CodemagicSocket.Service;

  return {
    name: SourceName.make("codemagic"),
    tools: tools(client),
    events: [buildStatusUpdated(client, socket)],
    instructions:
      "Codemagic: codemagic.buildStatusUpdated sends every status change of a build, or of every build in an app. Filter on status, branch, or pull_request in code. Read more with codemagic_get and codemagic_logs, and start or cancel a build with codemagic_start and codemagic_cancel. codemagic_artifacts creates public download links.",
  };
});

export const Codemagic = { source };
