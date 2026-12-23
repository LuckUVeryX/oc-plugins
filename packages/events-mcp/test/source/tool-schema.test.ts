import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { SourceName } from "../../src/source/contract.ts";
import type { Source } from "../../src/source/contract.ts";
import { makeTool } from "../../src/source/tool.ts";
import { scopedConnection } from "../support.ts";

const Label = Schema.String.annotate({ identifier: "Label" });

const source: Source = {
  name: SourceName.make("demo"),
  tools: {
    echo: makeTool({
      description: "Echo the label.",
      input: Schema.Struct({ label: Label }),
      run: ({ label }) => Effect.succeed(label),
    }),
  },
  events: [],
};

it.effect("a source tool whose input uses a named schema works over MCP", () =>
  Effect.gen(function* namedSchema() {
    const h = yield* scopedConnection({ sources: [source] });

    const result = yield* h.callRaw("demo_echo", { label: "hi" });
    expect(result.isError).toBeFalsy();
    expect(result.text).toContain("hi");
  }),
);
