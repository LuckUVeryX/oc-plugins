import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import { isName } from "../../src/harness/catalog.ts";
import { program as proxy } from "../../src/hub/proxy.ts";
import { program as hub } from "../../src/hub/serve.ts";

const name = process.argv.at(2);

if (name === undefined || !(name === "hub" || isName(name))) {
  throw new Error("Expected a hub or proxy harness");
}

const program = name === "hub" ? hub : proxy(name);

await Effect.runPromise(
  Clock.clockWith((clock) =>
    Effect.provideService(program, Clock.Clock, {
      currentTimeMillis: clock.currentTimeMillis,
      currentTimeNanos: clock.currentTimeNanos,
      monotonicTimeNanos: clock.monotonicTimeNanos,
      currentTimeMillisUnsafe: () => clock.currentTimeMillisUnsafe(),
      currentTimeNanosUnsafe: () => clock.currentTimeNanosUnsafe(),
      monotonicTimeNanosUnsafe: () => clock.monotonicTimeNanosUnsafe(),
      sleep: (duration) => clock.sleep(Duration.times(duration, 0.2)),
    }),
  ),
);
