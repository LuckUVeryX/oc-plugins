import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import manifest from "../package.json" with { type: "json" };

const Manifest = Schema.Struct({ version: Schema.String });

export const { version } = Result.getOrThrow(Schema.decodeResult(Manifest)(manifest));
