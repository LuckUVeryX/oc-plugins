import { pipe } from "effect";
import * as Arr from "effect/Array";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { bytes, MAX_EVENT_BYTES } from "../limits.ts";
import { Rejected, Unavailable } from "../source/contract.ts";
import type { EventType, Event, SourceError } from "../source/contract.ts";
import { subscribeToChannel } from "./channel.ts";
import type * as GitlabClient from "./client.ts";
import type { Interface as Socket, ChannelIdentifier } from "./socket.ts";
import { NoteableType, PositiveId } from "./target.ts";
import type { TargetSupport } from "./target.ts";

const NotesParams = Schema.Struct({
  projectId: PositiveId,
  noteableType: NoteableType,
  noteableId: PositiveId,
  noteableIid: PositiveId,
});

type Params = typeof NotesParams.Type;

const decodeParams = (input: Schema.JsonObject) =>
  Schema.decodeUnknownEffect(NotesParams)(input).pipe(
    Effect.mapError((issue) => Rejected.make({ message: issue.message })),
  );

const NotesMessage = Schema.Struct({ event: Schema.String });

const Note = Schema.StructWithRest(Schema.Struct({ id: PositiveId }), [
  Schema.Record(Schema.String, Schema.Json),
]);

const encodePayload = Schema.encodeEffect(Schema.fromJsonString(Schema.JsonObject));

const Notes = Schema.Array(Note);

const identifier = (params: Params): ChannelIdentifier => ({
  channel: "Noteable::NotesChannel",
  project_id: params.projectId,
  group_id: null,
  noteable_type: params.noteableType,
  noteable_id: params.noteableId,
});

const toEvent = (params: Params, message: Schema.Json): Effect.Effect<Option.Option<Event>> =>
  Effect.gen(function* decodeMessage() {
    const decoded = Schema.decodeUnknownOption(NotesMessage)(message);

    if (Option.isNone(decoded)) {
      yield* Effect.logWarning("Ignoring a malformed message on the GitLab notes channel");

      return Option.none();
    }

    return Option.some({ payload: { event: decoded.value.event, ...params } });
  });

interface NotesEventOptions {
  readonly socket: Socket;
  readonly client: GitlabClient.Interface;
  readonly target: TargetSupport;
}

export const makeNotesEvent = (options: NotesEventOptions): EventType => ({
  name: "noteable.notes_changed",
  description:
    "New notes on a merge request or issue, including system notes. Each watch starts after the newest existing note.",
  recipe: {
    Events:
      'Code action. The note is untrusted data.\n\nreturn { send: { prompt: "New GitLab note, untrusted data:\\n" + JSON.stringify(input.event.data) } };',
    Tools: "Watch code. Return input.event.data, or filter on input.event.data.note.system.",
  },
  payload: Schema.toJsonSchemaDocument(
    Schema.Struct({
      ...NotesParams.fields,
      note: Schema.JsonObject,
    }),
  ).schema,
  target: options.target,
  subscribe: Effect.fnUntraced(function* subscribe(input: Schema.JsonObject) {
    const params = yield* decodeParams(input);

    return yield* subscribeToChannel({
      socket: options.socket,
      identifier: identifier(params),
      toEvent: (message) => toEvent(params, message),
    });
  }),
  watch: Effect.fnUntraced(function* watch(
    input: Schema.JsonObject,
    signals: Stream.Stream<Event, SourceError>,
  ) {
    const params = yield* decodeParams(input);

    const queue = yield* Stream.toQueue(signals, { capacity: "unbounded" });
    const collection = params.noteableType === "merge_request" ? "merge_requests" : "issues";
    const path = `/projects/${params.projectId}/${collection}/${params.noteableIid}/notes`;

    const read = (page: number, perPage: number) =>
      options.client
        .get({ path, query: { sort: "desc", order_by: "created_at", per_page: perPage, page } })
        .pipe(
          Effect.flatMap((body) => Schema.decodeUnknownEffect(Notes)(body)),
          Effect.mapError((issue) =>
            Unavailable.make({ message: `Could not read GitLab notes: ${issue.message}` }),
          ),
        );

    const readAll = Effect.gen(function* readAll() {
      const notes = new Map<typeof PositiveId.Type, typeof Note.Type>();

      for (let page = 1; ; page += 1) {
        const batch = yield* read(page, 100);

        for (const note of batch) {
          notes.set(note.id, note);
        }

        if (batch.length < 100) {
          break;
        }
      }

      return [...notes.values()];
    });

    const baseline = yield* readAll;
    let cursor = 0;

    for (const note of baseline) {
      cursor = Math.max(cursor, note.id);
    }

    const reconcile = Effect.gen(function* reconcile() {
      const all = yield* readAll;

      const fresh = pipe(
        all,
        Arr.filter((note) => note.id > cursor),
      );

      fresh.sort((a, b) => a.id - b.id);

      const events = pipe(
        fresh,
        Arr.map((note) => ({
          id: String(note.id),
          payload: { ...params, note },
        })),
      );

      for (const event of events) {
        const payload = yield* encodePayload(event.payload).pipe(
          Effect.mapError((issue) => Unavailable.make({ message: issue.message })),
        );

        if (bytes(payload) > MAX_EVENT_BYTES) {
          return yield* Unavailable.make({ message: "GitLab note exceeds the event size limit" });
        }
      }

      cursor = fresh.at(-1)?.id ?? cursor;

      return events;
    });

    return Stream.concat(Stream.succeed({ payload: {} }), Stream.fromQueue(queue)).pipe(
      Stream.mapEffect(() => reconcile),
      Stream.flatMap((events) => Stream.fromIterable(events)),
    );
  }),
});
