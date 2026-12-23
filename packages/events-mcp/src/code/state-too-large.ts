import * as Schema from "effect/Schema";

import { MAX_CODE_BYTES } from "../limits.ts";

export class StateTooLarge extends Schema.TaggedError<
  StateTooLarge,
  { readonly brand: unique symbol }
>()("WatchState.TooLarge", {
  limit: Schema.Literal(MAX_CODE_BYTES),
}) {
  override get message() {
    return `Watch state exceeds ${this.limit} bytes; keep the stored JSON smaller`;
  }
}
