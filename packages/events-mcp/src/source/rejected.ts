import * as Schema from "effect/Schema";

export class Rejected extends Schema.TaggedError<Rejected, { readonly brand: unique symbol }>()(
  "Source.Rejected",
  {
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}
