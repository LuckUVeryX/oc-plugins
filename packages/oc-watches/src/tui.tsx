import { isSessionNotFoundError } from "@opencode/client";
import { Plugin, usePlugin } from "@opencode/plugin/tui";
import { Automation } from "@opencode/schema/automation";
import { RGBA } from "@opentui/core";
import { pipe } from "effect";
import * as Array from "effect/Array";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Function from "effect/Function";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as String from "effect/String";
import { createEffect, createMemo, createSignal, Index, on, onCleanup, Show } from "solid-js";

const { forEach } = Effect;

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
  | { kind: "ready"; watches: readonly AutomationRow[]; now: number }
  | { kind: "incompatible"; detail: string };

const sameIDs = (a: SessionTree | undefined, b: SessionTree) =>
  a?.length === b.length &&
  pipe(
    a,
    Array.every((id, index) => id === b[index]),
  );

const useSessionTree = (sessionID: () => string) => {
  const context = usePlugin();

  return createMemo(
    (): SessionTree => {
      const root = sessionID();

      const under = (id: string): boolean => {
        const parent = context.data.session.get(id)?.parentID;

        return parent !== undefined && (parent === root || under(parent));
      };

      return [root, ...Array.filter(context.data.session.family(root), under)];
    },
    undefined,
    { equals: sameIDs },
  );
};

class ListFailure extends Schema.TaggedError<ListFailure, { readonly brand: unique symbol }>()(
  "Watches.ListFailure",
  { cause: Schema.Unknown },
) {}

const useWatches = (sessionIDs: () => SessionTree) => {
  const context = usePlugin();
  const [result, setResult] = createSignal<WatchList>({ kind: "loading" });

  const list = (sessionID: string) =>
    Effect.tryPromise({
      try: (signal) => context.client.experimental.automation.list({ sessionID }, { signal }),
      catch: (cause) => ListFailure.make({ cause }),
    }).pipe(
      Effect.catchIf(
        ({ cause }) => isSessionNotFoundError(cause),
        () => Effect.succeed([]),
      ),
      Effect.timeout("5 seconds"),
      Effect.retry({ times: 2, while: Cause.isTimeoutError }),
    );

  createEffect(
    on(sessionIDs, (ids, previous) => {
      const refresh = forEach(ids, list, { concurrency: "unbounded" }).pipe(
        Effect.flatMap((lists) => decodeAutomationList(lists.flat())),
        Effect.zipWith(Clock.currentTimeMillis, (watches, now): WatchList => ({
          now,
          kind: "ready",
          watches,
        })),
        Effect.catchTag(["Watches.ListFailure", "TimeoutError"], () =>
          Effect.succeed<WatchList>({ kind: "unavailable" }),
        ),
        Effect.tap((value) => Effect.sync(() => setResult(value))),
        Effect.repeat(Schedule.spaced(refreshMs)),
        Effect.catchTag("SchemaError", (e) =>
          Effect.sync(() => setResult({ kind: "incompatible", detail: e.message })),
        ),
      );

      if (previous?.[0] !== ids[0]) {
        setResult({ kind: "loading" });
      }

      let cancel = Effect.runCallback(refresh);

      const restart = (event: { data: { sessionID: string } }) => {
        if (!ids.includes(event.data.sessionID)) {
          return;
        }

        cancel();
        cancel = Effect.runCallback(refresh);
      };

      const stops = pipe(
        runEnded,
        Array.map((type) => context.data.on(type, restart)),
      );

      onCleanup(() => {
        for (const stop of stops) {
          stop();
        }

        cancel();
      });
    }),
  );

  return result;
};

const expiryTime = new Intl.DateTimeFormat("en-US", {
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
});

const toRow = ({ name, expires, status, trigger }: AutomationRow, now: number): WatchRow[] => {
  if (status !== "active" || (expires !== undefined && expires <= now)) {
    return [];
  }

  switch (trigger.type) {
    case "at": {
      return [];
    }

    case "event": {
      return [
        {
          name,
          marker: "●",
          detail: expires === undefined ? undefined : expiryTime.format(expires),
        },
      ];
    }

    case "every": {
      const ms = Automation.durationMillis(trigger.every);
      const detail = Option.isSome(ms) ? Duration.format(Duration.millis(ms.value)) : trigger.every;

      return [{ name, marker: "↻", detail }];
    }

    case "cron": {
      return [{ name, marker: "▦", detail: String.trim(trigger.cron) }];
    }

    default: {
      return Function.absurd(trigger);
    }
  }
};

const WatchSidebar = (props: { sessionID: string }) => {
  const context = usePlugin();
  const result = useWatches(useSessionTree(() => props.sessionID));

  const rows = createMemo(() => {
    const value = result();

    if (value.kind !== "ready") {
      return [];
    }

    return pipe(
      value.watches,
      Array.flatMap((watch) => toRow(watch, value.now)),
    );
  });

  return (
    <>
      <Show when={result().kind === "incompatible"}>
        <text fg={RGBA.fromArray(context.theme.text.feedback.warning.base.buffer)}>
          Watches: update oc-watches
        </text>
      </Show>
      <Show when={rows().length > 0}>
        <box>
          <text fg={RGBA.fromArray(context.theme.text.base.buffer)}>
            <b>Watches ({rows().length})</b>
          </text>
          <Index each={rows()}>
            {(row) => (
              <box flexDirection="row" flexWrap="wrap" justifyContent="flex-end" columnGap={1}>
                <text
                  fg={RGBA.fromArray(context.theme.text.base.buffer)}
                  flexGrow={1}
                  maxHeight={2}
                  wrapMode="word"
                >
                  <span style={{ fg: context.theme.text.muted }}>{row().marker} </span>
                  {row().name}
                </text>
                <Show when={row().detail}>
                  {(detail) => (
                    <text fg={RGBA.fromArray(context.theme.text.muted.buffer)}>{detail()}</text>
                  )}
                </Show>
              </box>
            )}
          </Index>
        </box>
      </Show>
    </>
  );
};

export default Plugin.define({
  id: "oc-watches",
  setup(context) {
    context.ui.slot({
      append: "sidebar.content",
      render: WatchSidebar,
    });
  },
});
