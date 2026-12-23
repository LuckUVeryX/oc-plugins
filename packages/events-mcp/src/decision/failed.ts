import * as Schema from "effect/Schema";

export class Failed extends Schema.TaggedError<Failed, { readonly brand: unique symbol }>()(
  "DecisionModel.Failed",
  {
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}
