import { isSessionNotFoundError, type SessionInfo } from "@opencode/client";
import { Plugin, usePlugin } from "@opencode/plugin/tui";
import { Automation } from "@opencode/schema/automation";
import type { ScrollBoxRenderable } from "@opentui/core";
import { useTerminalDimensions } from "@opentui/solid";
import { Cause, Duration, Effect, Fiber, Schedule, Schema } from "effect";
import {
  createEffect,
  createMemo,
  createSignal,
  Index,
  Match,
  on,
  onCleanup,
  Show,
  Switch,
} from "solid-js";

const refreshMs = 5_000;
const openWatchesCommand = "oc-watches.open";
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
type Activity = Watch["status"];
type FetchedSession = SessionInfo | "loading" | "deleted";

function notExpired(watch: Watch, now: number) {
  return watch.expires === undefined || watch.expires > now;
}

function isWatch(automation: AutomationRow): automation is Watch {
  return automation.trigger.type === "event" && automation.status !== "done";
}

// Listing every automation is slow on servers with a long history, so reopening a view
// shows the last list while the refresh runs.
const lastReady = new Map<string | undefined, WatchList>();
const [fetched, setFetched] = createSignal(new Map<string, FetchedSession>());

function useWatches(sessionID: () => string | undefined) {
  const context = usePlugin();
  const [result, setResult] = createSignal<WatchList>({ kind: "loading" });

  createEffect(
    on(sessionID, (id) => {
      const refresh = Effect.tryPromise((signal) =>
        context.client.experimental.automation.list(
          id === undefined ? undefined : { sessionID: id },
          { signal },
        ),
      ).pipe(
        Effect.timeout("5 seconds"),
        Effect.retry({ times: 2, while: Cause.isTimeoutError }),
        Effect.flatMap(decodeAutomationList),
        Effect.map((automations): WatchList => ({
          kind: "ready",
          watches: automations.filter(isWatch),
        })),
        Effect.catchTags({
          UnknownError: () => Effect.succeed<WatchList>({ kind: "unavailable" }),
          TimeoutError: () => Effect.succeed<WatchList>({ kind: "unavailable" }),
        }),
        Effect.tap((value) =>
          Effect.sync(() => {
            if (value.kind === "ready") lastReady.set(id, value);
            setResult(value);
          }),
        ),
        Effect.repeat(Schedule.spaced(refreshMs)),
        Effect.catchTag("SchemaError", (e) =>
          Effect.sync(() => setResult({ kind: "incompatible", detail: e.message })),
        ),
      );

      setResult(lastReady.get(id) ?? { kind: "loading" });
      const fiber = Effect.runFork(refresh);
      onCleanup(() => {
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
  const result = useWatches(() => props.sessionID);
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
        <text fg={context.theme.text.feedback.warning.base}>
          Watches: update oc-watches (/watches)
        </text>
      </Show>
      <Show when={rows().length > 0}>
        <box>
          <text
            fg={context.theme.text.base}
            alignSelf="flex-start"
            onMouseUp={() => context.keymap.dispatch(openWatchesCommand)}
          >
            <b>Watches ({rows().length}) ›</b>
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

function groupWatches(watches: readonly Watch[]) {
  const groups = new Map<Watch["sessionID"], Watch[]>();
  for (const watch of watches) {
    const group = groups.get(watch.sessionID);
    if (group) group.push(watch);
    else groups.set(watch.sessionID, [watch]);
  }
  return groups;
}

function WatchRow(props: { watch: Watch; now: number }) {
  const context = usePlugin();
  return (
    <box paddingLeft={2} flexDirection="row" gap={1}>
      <text
        fg={context.theme.text.base}
        flexGrow={1}
        flexShrink={1}
        minWidth={0}
        wrapMode="none"
        truncate
      >
        {props.watch.name}
      </text>
      <Show when={props.watch.status === "active" ? props.watch.expires : undefined}>
        {(expires) => (
          <text fg={context.theme.text.muted} flexShrink={0} wrapMode="none">
            {remainingTime(expires() - props.now)}
          </text>
        )}
      </Show>
    </box>
  );
}

function WatchesDialog() {
  const context = usePlugin();
  const dimensions = useTerminalDimensions();
  const [filter, setFilter] = createSignal<Activity>("active");
  const session = (sessionID: string) =>
    context.data.session.get(sessionID) ?? fetched().get(sessionID);
  const result = useWatches(() => undefined);
  createEffect(() => {
    const value = result();
    if (value.kind !== "ready") return;
    for (const { sessionID } of value.watches) {
      if (sessionID === undefined || session(sessionID)) continue;
      const record = (info: FetchedSession | undefined) =>
        setFetched((previous) => {
          const next = new Map(previous);
          if (info === undefined) next.delete(sessionID);
          else next.set(sessionID, info);
          return next;
        });
      record("loading");
      void context.client.session
        .get({ sessionID })
        .then(record, (error) => record(isSessionNotFoundError(error) ? "deleted" : undefined));
    }
  });
  const isDeletedOrArchived = (sessionID: string | undefined) => {
    if (sessionID === undefined) return false;
    const info = session(sessionID);
    return info === "deleted" || (typeof info === "object" && info.time.archived !== undefined);
  };
  const partition = createMemo(() => {
    const value = result();
    const now = Date.now();
    const lists: Record<Activity, Watch[]> = { active: [], paused: [] };
    if (value.kind === "ready") {
      for (const watch of value.watches) {
        if (!isDeletedOrArchived(watch.sessionID) && notExpired(watch, now))
          lists[watch.status].push(watch);
      }
      lists.active.sort((a, b) => (a.expires ?? Infinity) - (b.expires ?? Infinity));
    }
    return { ...lists, now };
  });
  const groups = createMemo(() => {
    const watches = partition()[filter()];
    return Array.from(groupWatches(watches), ([id, watches]) => {
      if (id === undefined) return { title: "No session", watches };
      const info = session(id);
      const title = typeof info === "object" ? info.title?.trim() : undefined;
      const directory = watches[0]?.directory.split(/[\\/]/u).filter(Boolean).at(-1);
      return { title: title || directory || id, watches };
    });
  });

  const incompatibleDetail = () => {
    const value = result();
    return value.kind === "incompatible" ? value.detail : undefined;
  };

  let scroll: ScrollBoxRenderable | undefined;

  context.keymap.layer(() => ({
    mode: "modal",
    commands: [
      {
        bind: "ctrl+a",
        title: "Toggle paused watches",
        run() {
          setFilter(filter() === "active" ? "paused" : "active");
          scroll?.scrollTo(0);
        },
      },
      { bind: "up,k", title: "Scroll up", run: () => scroll?.scrollBy(-1) },
      { bind: "down,j", title: "Scroll down", run: () => scroll?.scrollBy(1) },
      { bind: "pageup", title: "Previous page", run: () => scroll?.scrollBy(-1, "viewport") },
      { bind: "pagedown", title: "Next page", run: () => scroll?.scrollBy(1, "viewport") },
      { bind: "home", title: "Scroll to top", run: () => scroll?.scrollTo(0) },
      { bind: "end", title: "Scroll to bottom", run: () => scroll?.scrollTo(Infinity) },
    ],
  }));

  return (
    <box paddingLeft={3} paddingRight={3} paddingBottom={1} gap={1}>
      <text fg={context.theme.text.base}>
        <b>{filter() === "active" ? "Watches" : "Paused watches"}</b>
      </text>
      <scrollbox
        ref={(node) => (scroll = node)}
        maxHeight={Math.max(1, Math.floor(dimensions().height * 0.65) - 5)}
        horizontalScrollbarOptions={{ visible: false }}
      >
        <Switch
          fallback={
            <text fg={context.theme.text.muted}>
              {filter() === "active" ? "No watches" : "No paused watches"}
            </text>
          }
        >
          <Match when={result().kind === "loading"}>
            <text fg={context.theme.text.muted}>Loading watches…</text>
          </Match>
          <Match when={result().kind === "unavailable"}>
            <text fg={context.theme.text.feedback.error.base}>Could not load watches.</text>
          </Match>
          <Match when={incompatibleDetail()}>
            {(detail) => (
              <box>
                <text fg={context.theme.text.feedback.error.base} wrapMode="word">
                  This version of oc-watches can't read OpenCode's watches. Update the plugin.
                </text>
                <text fg={context.theme.text.muted} wrapMode="word">
                  {detail()}
                </text>
              </box>
            )}
          </Match>
          <Match when={groups().length > 0}>
            <Index each={groups()}>
              {(group, index) => (
                <box marginTop={index === 0 ? 0 : 1}>
                  <text fg={context.theme.text.base} wrapMode="word">
                    <b>{group().title}</b>
                  </text>
                  <Index each={group().watches}>
                    {(watch) => <WatchRow watch={watch()} now={partition().now} />}
                  </Index>
                </box>
              )}
            </Index>
          </Match>
        </Switch>
      </scrollbox>
      <Show when={partition()[filter() === "active" ? "paused" : "active"].length > 0}>
        <text fg={context.theme.text.muted}>
          {`ctrl+a ${filter() === "active" ? "paused" : "active"} (${
            partition()[filter() === "active" ? "paused" : "active"].length
          })`}
        </text>
      </Show>
    </box>
  );
}

export default Plugin.define({
  id: "oc-watches",
  setup(context) {
    context.ui.slot({
      append: "sidebar.content",
      render: WatchSidebar,
    });
    context.keymap.layer(() => ({
      mode: "global",
      commands: [
        {
          id: openWatchesCommand,
          title: "Watches",
          palette: true,
          slash: { name: "watches" },
          run() {
            context.ui.dialog.show(() => <WatchesDialog />);
            context.ui.dialog.set({ size: "large", centered: true });
          },
        },
      ],
    }));
  },
});
