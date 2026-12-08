import { isSessionNotFoundError } from "@opencode/client";
import { Plugin, usePlugin } from "@opencode/plugin/tui";
import { Automation } from "@opencode/schema/automation";
import { Cause, Duration, Effect, Fiber, Schedule, Schema } from "effect";
import { createEffect, createMemo, createSignal, Index, on, onCleanup, Show } from "solid-js";

const refreshMs = 30_000;
const runEnded = [
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
] as const;
const decodeAutomationList = Schema.decodeUnknownEffect(
  Schema.Array(Schema.toEncoded(Automation.Info)),
);
type AutomationRow = typeof Automation.Info.Encoded;
type Watch = AutomationRow & {
  trigger: Extract<AutomationRow["trigger"], { type: "event" }>;
  status: Exclude<AutomationRow["status"], "done">;
};
type WatchList =
  | { kind: "loading" }
  | { kind: "unavailable" }
  | { kind: "ready"; watches: Watch[] }
  | { kind: "incompatible"; detail: string };

function notExpired(watch: Watch, now: number) {
  return watch.expires === undefined || watch.expires > now;
}

function isWatch(automation: AutomationRow): automation is Watch {
  return automation.trigger.type === "event" && automation.status !== "done";
}

function sameIDs(a: readonly string[], b: readonly string[]) {
  return a.length === b.length && a.every((id, index) => id === b[index]);
}

/** The session first, then the subagent sessions under it that the TUI has loaded. */
function useSessionTree(sessionID: () => string) {
  const context = usePlugin();
  return createMemo(
    () => {
      const root = sessionID();
      const under = (id: string): boolean => {
        const parent = context.data.session.get(id)?.parentID;
        return parent !== undefined && (parent === root || under(parent));
      };
      return [root, ...context.data.session.family(root).filter(under)];
    },
    [],
    { equals: sameIDs },
  );
}

function useWatches(sessionIDs: () => string[]) {
  const context = usePlugin();
  const [result, setResult] = createSignal<WatchList>({ kind: "loading" });

  createEffect(
    on(sessionIDs, (ids, previous) => {
      const list = (sessionID: string) =>
        Effect.tryPromise((signal) =>
          context.client.experimental.automation
            .list({ sessionID }, { signal })
            .catch((error) => (isSessionNotFoundError(error) ? [] : Promise.reject(error))),
        ).pipe(
          Effect.timeout("5 seconds"),
          Effect.retry({ times: 2, while: Cause.isTimeoutError }),
        );
      const refresh = Effect.forEach(ids, list, { concurrency: "unbounded" }).pipe(
        Effect.flatMap((lists) => decodeAutomationList(lists.flat())),
        Effect.map((automations): WatchList => ({
          kind: "ready",
          watches: automations.filter(isWatch),
        })),
        Effect.catchTags({
          UnknownError: () => Effect.succeed<WatchList>({ kind: "unavailable" }),
          TimeoutError: () => Effect.succeed<WatchList>({ kind: "unavailable" }),
        }),
        Effect.tap((value) => Effect.sync(() => setResult(value))),
        Effect.repeat(Schedule.spaced(refreshMs)),
        Effect.catchTag("SchemaError", (e) =>
          Effect.sync(() => setResult({ kind: "incompatible", detail: e.message })),
        ),
      );

      if (previous?.[0] !== ids[0]) setResult({ kind: "loading" });
      let fiber = Effect.runFork(refresh);
      // Agents change watches during a run, so read them when a run in the tree ends.
      const restart = (event: { data: { sessionID: string } }) => {
        if (!ids.includes(event.data.sessionID)) return;
        Effect.runFork(Fiber.interrupt(fiber));
        fiber = Effect.runFork(refresh);
      };
      const stops = runEnded.map((type) => context.data.on(type, restart));
      onCleanup(() => {
        stops.forEach((stop) => stop());
        Effect.runFork(Fiber.interrupt(fiber));
      });
    }),
  );

  return result;
}

function remainingTime(ms: number) {
  const { days, hours, minutes } = Duration.parts(Duration.millis(ms));
  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${minutes}m`;
  return minutes > 0 ? `${minutes}m` : "<1m";
}

function WatchSidebar(props: { sessionID: string }) {
  const context = usePlugin();
  const result = useWatches(useSessionTree(() => props.sessionID));
  const rows = createMemo(() => {
    const value = result();
    if (value.kind !== "ready") return [];
    const now = Date.now();
    return value.watches.flatMap((watch) => {
      if (watch.status !== "active" || !notExpired(watch, now)) return [];
      const { name, expires } = watch;
      return [{ name, expiry: expires === undefined ? "No expiry" : remainingTime(expires - now) }];
    });
  });

  return (
    <>
      <Show when={result().kind === "incompatible"}>
        <text fg={context.theme.text.feedback.warning.base}>Watches: update oc-watches</text>
      </Show>
      <Show when={rows().length > 0}>
        <box>
          <text fg={context.theme.text.base}>
            <b>Watches ({rows().length})</b>
          </text>
          <Index each={rows()}>
            {(row) => (
              <box flexDirection="row" gap={1}>
                <text
                  fg={context.theme.text.base}
                  flexGrow={1}
                  minWidth={0}
                  maxHeight={2}
                  wrapMode="word"
                >
                  {row().name}
                </text>
                <text fg={context.theme.text.muted} flexShrink={0} wrapMode="none">
                  {row().expiry}
                </text>
              </box>
            )}
          </Index>
        </box>
      </Show>
    </>
  );
}

export default Plugin.define({
  id: "oc-watches",
  setup(context) {
    context.ui.slot({
      append: "sidebar.content",
      render: WatchSidebar,
    });
  },
});
