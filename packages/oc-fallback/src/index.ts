import { Model, Plugin } from "@opencode/plugin/effect";
import type { SessionRequestKind } from "@opencode/plugin/effect/session";
import { Effect, Schema } from "effect";

const Options = Schema.Struct({
  fallbacks: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
});

function modelKey(ref: Model.Ref): string {
  return `${ref.providerID}/${ref.id}`;
}

export function makeFallbacks(config: Readonly<Record<string, string>>) {
  const fallbacks = new Map<string, Model.Ref>();
  for (const [primary, fallback] of Object.entries(config)) {
    const { providerID, id } = Model.Ref.parse(fallback);
    fallbacks.set(modelKey(Model.Ref.parse(primary)), { providerID, id });
  }

  const primary = new Map<string, string>();
  return {
    size: fallbacks.size,
    record(sessionID: string, kind: SessionRequestKind, model: Model.Ref) {
      const key = modelKey(model);
      if (kind === "primary" && fallbacks.has(key)) primary.set(sessionID, key);
      else primary.delete(sessionID);
    },
    forRetry(sessionID: string, errorType: string, model: Model.Ref): Model.Ref | undefined {
      if (errorType !== "provider.free-limit") return;
      const key = modelKey(model);
      if (primary.get(sessionID) !== key) return;
      const destination = fallbacks.get(key);
      if (!destination || model.variant === undefined) return destination;
      return { ...destination, variant: model.variant };
    },
  };
}

export default Plugin.define({
  id: "oc-fallback",
  effect: (ctx) =>
    Effect.gen(function* () {
      const options = yield* Schema.decodeUnknownEffect(Options)(ctx.options).pipe(Effect.orDie);
      const fallbacks = makeFallbacks(options.fallbacks ?? {});
      if (fallbacks.size === 0)
        return yield* Effect.logInfo("oc-fallback: no fallbacks configured");

      yield* ctx.session.hook("model.request", ({ sessionID, kind, model }) =>
        Effect.sync(() => fallbacks.record(sessionID, kind, model)),
      );

      yield* ctx.session.hook(
        "retry",
        Effect.fnUntraced(
          function* (event) {
            const model = fallbacks.forRetry(event.sessionID, event.error.type, event.model);
            if (!model) return;
            yield* ctx.session.switchModel({ sessionID: event.sessionID, model });
            event.decision = { retry: true, delay: 0 };
          },
          (effect, event) =>
            Effect.catch(effect, (error) =>
              Effect.logError(
                `oc-fallback: failed to switch session ${event.sessionID}: ${String(error)}`,
              ),
            ),
        ),
      );

      yield* Effect.logInfo(`oc-fallback: installed ${fallbacks.size} fallback(s)`);
    }),
});
