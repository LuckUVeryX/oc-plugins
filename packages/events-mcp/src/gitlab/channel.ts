import * as Effect from "effect/Effect";
import * as Function from "effect/Function";
import type * as Option from "effect/Option";
import * as Result from "effect/Result";
import type * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import type { Event, SourceError, Feed } from "../source/contract.ts";
import type { Interface as Socket, ChannelIdentifier } from "./socket.ts";

export const subscribeToChannel = (options: {
  readonly socket: Socket;
  readonly identifier: ChannelIdentifier;
  readonly toEvent: (message: Schema.Json) => Effect.Effect<Option.Option<Event>, SourceError>;
}): Effect.Effect<Feed, SourceError, Scope.Scope> =>
  Effect.gen(function* openChannel() {
    const messages = yield* options.socket.subscribe(options.identifier);

    return {
      events: messages.pipe(
        Stream.mapEffect(options.toEvent),
        Stream.filterMap((event) => Result.fromOption(event, Function.constVoid)),
      ),
      health: options.socket.health,
    };
  });
