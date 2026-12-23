import { Plugin } from "@opencode/plugin/effect";
import * as Effect from "effect/Effect";

import { SessionFailure, start, subscribe } from "./idle.ts";

const sessionFailure = (cause: unknown) => SessionFailure.make({ cause });

export default Plugin.define({
  id: "oc-idle",
  effect: (ctx) => {
    const get = Effect.fn("oc-idle.getSession")(
      ctx.session.get.bind(ctx.session),
      Effect.mapError(sessionFailure),
    );

    const compact = Effect.fn("oc-idle.compact")(
      ctx.session.compact.bind(ctx.session),
      Effect.mapError(sessionFailure),
      Effect.asVoid,
    );

    return Effect.suspend(() =>
      start({
        options: ctx.options,
        events: subscribe(ctx),
        getSession: (sessionID) => get({ sessionID }),
        compact: (sessionID) => compact({ sessionID }),
      }),
    );
  },
});
