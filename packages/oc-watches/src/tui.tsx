import { isSessionNotFoundError } from "@opencode/client";
import { Plugin, usePlugin } from "@opencode/plugin/tui";
import { Automation } from "@opencode/schema/automation";
import { Cause, Duration, Effect, Option, Schedule, Schema } from "effect";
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
type SessionTree = readonly [root: string, ...descendants: string[]];
type WatchRow = { name: string } & (
  | { marker: "●"; detail: string | undefined }
  | { marker: "↻" | "▦"; detail: string }
);
type WatchList =
  | { kind: "loading" }
  | { kind: "unavailable" }
  | { kind: "ready"; watches: readonly AutomationRow[] }
  | { kind: "incompatible"; detail: string };

function sameIDs(a: SessionTree | undefined, b: SessionTree) {
  return a?.length === b.length && a.every((id, index) => id === b[index]);
}

/** The session first, then the subagent sessions under it that the TUI has loaded. */
function useSessionTree(sessionID: () => string) {
  const context = usePlugin();
  return createMemo(
    (): SessionTree => {
      const root = sessionID();
      const under = (id: string): boolean => {
        const parent = context.data.session.get(id)?.parentID;
        return parent !== undefined && (parent === root || under(parent));
      };
      return [root, ...context.data.session.family(root).filter(under)];
    },
    undefined,
    { equals: sameIDs },
  );
}

function useWatches(sessionIDs: () => SessionTree) {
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
          watches: automations,
        })),
        Effect.catchTag(["UnknownError", "TimeoutError"], () =>
          Effect.succeed<WatchList>({ kind: "unavailable" }),
        ),
        Effect.tap((value) => Effect.sync(() => setResult(value))),
        Effect.repeat(Schedule.spaced(refreshMs)),
        Effect.catchTag("SchemaError", (e) =>
          Effect.sync(() => setResult({ kind: "incompatible", detail: e.message })),
        ),
      );

      if (previous?.[0] !== ids[0]) setResult({ kind: "loading" });
      let cancel = Effect.runCallback(refresh);
      // Agents change watches during a run, so read them when a run in the tree ends.
      const restart = (event: { data: { sessionID: string } }) => {
        if (!ids.includes(event.data.sessionID)) return;
        cancel();
        cancel = Effect.runCallback(refresh);
      };
      const stops = runEnded.map((type) => context.data.on(type, restart));
      onCleanup(() => {
        stops.forEach((stop) => stop());
        cancel();
      });
    }),
  );

  return result;
}

const expiryTime = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
});

function toRow({ name, expires, status, trigger }: AutomationRow, now: number): WatchRow[] {
  if (status !== "active" || (expires !== undefined && expires <= now)) return [];
  switch (trigger.type) {
    case "at":
      return [];
    case "event":
      return [
        {
          name,
          marker: "●",
          detail: expires === undefined ? undefined : expiryTime.format(expires),
        },
      ];
    case "every": {
      const ms = Automation.durationMillis(trigger.every);
      const detail = Option.isSome(ms) ? Duration.format(Duration.millis(ms.value)) : trigger.every;
      return [{ name, marker: "↻", detail }];
    }
    case "cron":
      return [{ name, marker: "▦", detail: trigger.cron.trim() }];
  }
}

function WatchSidebar(props: { sessionID: string }) {
  const context = usePlugin();
  const result = useWatches(useSessionTree(() => props.sessionID));
  const rows = createMemo(() => {
    const value = result();
    if (value.kind !== "ready") return [];
    const now = Date.now();
    return value.watches.flatMap((watch) => toRow(watch, now));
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
              <box flexDirection="row" flexWrap="wrap" justifyContent="flex-end" columnGap={1}>
                <text fg={context.theme.text.base} flexGrow={1} maxHeight={2} wrapMode="word">
                  <span style={{ fg: context.theme.text.muted }}>{row().marker} </span>
                  {row().name}
                </text>
                <Show when={row().detail}>
                  {(detail) => <text fg={context.theme.text.muted}>{detail()}</text>}
                </Show>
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
