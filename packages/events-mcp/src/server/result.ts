import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

import type { Catalogue } from "./server.ts";

type Output = Schema.Json | { readonly events: Catalogue };

const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

export const render = (value: Output) =>
  Predicate.isString(value) ? Effect.succeed(value) : encode(value);

const content = (message: string) => ({
  content: [{ type: "text" as const, text: message }],
});

const failure = (error: { readonly message: string }) => ({
  ...content(error.message),
  isError: true,
});

export const toolResult = <A extends Output, E extends { readonly message: string }>(
  effect: Effect.Effect<A, E>,
) => effect.pipe(Effect.flatMap(render), Effect.match({ onFailure: failure, onSuccess: content }));

export const text = (value: Output) => Effect.succeed(value).pipe(toolResult);
