#!/usr/bin/env bun
import * as Array from "effect/Array";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";

import { isName, names } from "./harness/catalog.ts";

const name = process.argv.at(2);

if (name === "hub") {
  const { main } = await import("./hub/serve.ts");
  main();
} else if (name !== undefined && isName(name)) {
  const { main } = await import("./hub/proxy.ts");
  await main(name);
} else {
  const reason = name === undefined ? "no harness given" : `unknown harness "${name}"`;
  await Effect.runPromise(
    Console.error(`events-mcp: ${reason}. Use one of: ${Array.join(names, ", ")}.`),
  );
  process.exit(1);
}
