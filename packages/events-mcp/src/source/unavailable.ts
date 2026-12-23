import * as Schema from "effect/Schema";

export class Unavailable extends Schema.TaggedError<
  Unavailable,
  { readonly brand: unique symbol }
>()("Source.Unavailable", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}
