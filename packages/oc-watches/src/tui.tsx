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
const expiryFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
  timeZoneName: "short",
});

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
type Scope = "session" | "all";

function isWatch(automation: AutomationRow): automation is Watch {
  return automation.trigger.type === "event" && automation.status !== "done";
}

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
        Effect.tap((value) => Effect.sync(() => setResult(value))),
        Effect.repeat(Schedule.spaced(refreshMs)),
        Effect.catchTag("SchemaError", (e) =>
          Effect.sync(() => setResult({ kind: "incompatible", detail: e.message })),
        ),
      );

      setResult({ kind: "loading" });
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
    return value.watches.flatMap(({ name, status, expires }) => {
      if (status !== "active" || (expires !== undefined && expires <= now)) return [];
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

function WatchRow(props: { watch: Watch; indent: boolean }) {
  const context = usePlugin();
  const paused = () => props.watch.status === "paused";
  const expiry = () => {
    const value = props.watch.expires;
    return value === undefined ? "No expiry" : `Expires ${expiryFormat.format(value)}`;
  };
  return (
    <box paddingLeft={props.indent ? 2 : 0}>
      <box flexDirection="row" gap={1}>
        <text fg={context.theme.text.base} flexGrow={1} minWidth={0} wrapMode="word">
          {props.watch.name}
        </text>
        <text
          fg={paused() ? context.theme.text.feedback.warning.base : context.theme.text.muted}
          flexShrink={0}
        >
          {paused() ? "Paused" : "Active"}
        </text>
      </box>
      <text fg={context.theme.text.muted} wrapMode="word">
        {expiry()} · {props.watch.trigger.server}/{props.watch.trigger.event}
      </text>
    </box>
  );
}

function WatchesDialog(props: { sessionID: string | undefined }) {
  const context = usePlugin();
  const dimensions = useTerminalDimensions();
  const [scope, setScope] = createSignal<Scope>(props.sessionID === undefined ? "all" : "session");
  const result = useWatches(() => (scope() === "session" ? props.sessionID : undefined));
  const groups = createMemo(() => {
    const value = result();
    if (value.kind !== "ready" || value.watches.length === 0) return [];
    if (scope() === "session") return [{ title: undefined, watches: value.watches }];
    return Array.from(groupWatches(value.watches), ([id, watches]) => {
      if (id === undefined) return { title: "No owning session", watches };
      const title = context.data.session.get(id)?.title?.trim();
      const directory = watches[0]?.directory.split(/[\\/]/u).filter(Boolean).at(-1);
      return {
        title: title || (directory ? `${directory} · Session ${id}` : `Session ${id}`),
        watches,
      };
    });
  });

  const incompatibleDetail = () => {
    const value = result();
    return value.kind === "incompatible" ? value.detail : undefined;
  };

  let scroll: ScrollBoxRenderable | undefined;

  function chooseScope(next: Scope) {
    if (scope() === next) return;
    setScope(next);
    scroll?.scrollTo(0);
  }

  context.keymap.layer(() => ({
    mode: "modal",
    commands: [
      {
        bind: "left,right,tab,shift+tab",
        title: "Switch scope",
        enabled: props.sessionID !== undefined,
        run: () => chooseScope(scope() === "session" ? "all" : "session"),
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
      <box flexDirection="row" justifyContent="space-between">
        <text fg={context.theme.text.base}>
          <b>Watches</b>
        </text>
        <text fg={context.theme.text.muted} onMouseUp={() => context.ui.dialog.clear()}>
          esc
        </text>
      </box>
      <box flexDirection="row" gap={2}>
        <Show when={props.sessionID !== undefined}>
          <text
            fg={scope() === "session" ? context.theme.text.base : context.theme.text.muted}
            onMouseUp={() => chooseScope("session")}
          >
            {scope() === "session" ? "[This session]" : "This session"}
          </text>
        </Show>
        <text
          fg={scope() === "all" ? context.theme.text.base : context.theme.text.muted}
          onMouseUp={() => chooseScope("all")}
        >
          {scope() === "all" ? "[All sessions]" : "All sessions"}
        </text>
      </box>
      <scrollbox
        ref={(node) => (scroll = node)}
        maxHeight={Math.max(1, Math.floor(dimensions().height * 0.65) - 5)}
        horizontalScrollbarOptions={{ visible: false }}
      >
        <Switch
          fallback={
            <text fg={context.theme.text.muted}>
              {scope() === "session"
                ? "No watches in this session."
                : "No watches across sessions."}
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
                  <Show when={group().title}>
                    {(title) => (
                      <text fg={context.theme.text.base} wrapMode="word">
                        <b>{title()}</b>
                      </text>
                    )}
                  </Show>
                  <Index each={group().watches}>
                    {(watch) => <WatchRow watch={watch()} indent={Boolean(group().title)} />}
                  </Index>
                </box>
              )}
            </Index>
          </Match>
        </Switch>
      </scrollbox>
      <text fg={context.theme.text.muted}>
        {props.sessionID !== undefined ? "tab switch scope   " : ""}↑/↓ scroll
      </text>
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
            const route = context.ui.router.current();
            const sessionID = route.type === "session" ? route.sessionID : undefined;
            context.ui.dialog.show(() => <WatchesDialog sessionID={sessionID} />);
            context.ui.dialog.set({ size: "large", centered: true });
          },
        },
      ],
    }));
  },
});
