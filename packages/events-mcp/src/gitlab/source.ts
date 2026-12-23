import { pipe } from "effect";
import * as Array from "effect/Array";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { SourceName, Rejected } from "../source/contract.ts";
import type { EventType, Event, Source, SourceError } from "../source/contract.ts";
import * as GitlabAuth from "./auth.ts";
import { decodeGitlabCatalog } from "./catalog.ts";
import type { GitlabEvent } from "./catalog.ts";
import { subscribeToChannel } from "./channel.ts";
import * as GitlabClient from "./client.ts";
import generated from "./events.json";
import * as Notes from "./notes.ts";
import * as GitlabSocket from "./socket.ts";
import { targetFor } from "./target.ts";
import type { TargetSupport } from "./target.ts";

const { forEach } = Effect;

const catalog = decodeGitlabCatalog(generated);

const GraphqlMessage = Schema.Struct({
  result: Schema.Struct({
    data: Schema.JsonObject.pipe(Schema.NullOr, Schema.optionalKey),
    errors: Schema.Struct({ message: Schema.String }).pipe(
      Schema.Array,
      Schema.NullOr,
      Schema.optionalKey,
    ),
  }).pipe(Schema.NullOr, Schema.optionalKey),
});

const toEvent = (
  event: GitlabEvent,
  message: Schema.Json,
): Effect.Effect<Option.Option<Event>, SourceError> =>
  Effect.gen(function* decodeEvent() {
    const decoded = Schema.decodeUnknownOption(GraphqlMessage)(message);

    if (Option.isNone(decoded)) {
      yield* Effect.logWarning(`Ignoring a malformed GitLab message for ${event.name}`);

      return Option.none();
    }

    const { result } = decoded.value;

    if (result === null || result === undefined) {
      return Option.none();
    }

    const errors = result.errors ?? [];

    if (errors.length > 0) {
      const messageText = pipe(
        errors,
        Array.map((issue) => issue.message),
        Array.join("; "),
      );

      return yield* Rejected.make({ message: messageText });
    }

    const { data } = result;

    if (data === null || data === undefined) {
      return Option.none();
    }

    const payload = data[event.name];
    const object = Schema.decodeUnknownOption(Schema.JsonObject)(payload);

    if (Option.isNone(object)) {
      if (payload !== null && payload !== undefined) {
        yield* Effect.logWarning(`Ignoring a non-object GitLab payload for ${event.name}`);
      }

      return Option.none();
    }

    return Option.some({ payload: object.value });
  });

const identifierFor = (
  event: GitlabEvent,
  variables: Schema.JsonObject,
): GitlabSocket.ChannelIdentifier => ({
  channel: "GraphqlChannel",
  query: event.query,
  variables,
  operationName: null,
  nonce: SecureRandom.uuidV4Unsafe(),
});

const graphqlEvent = (options: {
  readonly event: GitlabEvent;
  readonly socket: GitlabSocket.Interface;
  readonly target: TargetSupport;
}): EventType => ({
  name: options.event.name,
  description: options.event.description,
  payload: options.event.payload,
  target: options.target,
  subscribe: (params) =>
    subscribeToChannel({
      socket: options.socket,
      identifier: identifierFor(options.event, params),
      toEvent: (message) => toEvent(options.event, message),
    }),
});

export const source: Effect.Effect<
  Source,
  never,
  GitlabAuth.Service | GitlabClient.Service | GitlabSocket.Service
> = Effect.gen(function* source() {
  const identity = yield* GitlabAuth.Service;
  const client = yield* GitlabClient.Service;
  const socket = yield* GitlabSocket.Service;

  const supportFor = Effect.fnUntraced(function* resolveSupport(event: string) {
    const support = targetFor({ event, host: identity.host, client });

    if (support !== undefined) {
      return support;
    }

    return yield* Effect.die(new Error(`No target table entry for GitLab event ${event}`));
  });

  const events = yield* forEach(
    catalog.events,
    (event) =>
      supportFor(event.name).pipe(Effect.map((target) => graphqlEvent({ event, socket, target }))),
    { concurrency: 1 },
  );

  const target = yield* supportFor("noteable.notes_changed");

  return {
    name: SourceName.make("gitlab"),
    tools: { get: GitlabClient.makeGetTool(client) },
    events: [...events, Notes.makeNotesEvent({ socket, client, target })],
    instructions:
      "GitLab events take a target, a link or shorthand such as group/project!123. The server reads the resource to check access. Read more with gitlab_get, before arming a watch or from its code. Job logs and raw files return text that watch code can slice.",
  };
});

export const Gitlab = { source };
