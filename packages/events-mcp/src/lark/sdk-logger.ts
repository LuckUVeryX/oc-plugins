import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Logger from "effect/Logger";

const write = Effect.runSyncWith(Context.make(Logger.LogToStderr, true));

export const sdkLogger = {
  error: (...message: readonly unknown[]) => {
    write(Effect.logError(...message));
  },
  warn: (...message: readonly unknown[]) => {
    write(Effect.logWarning(...message));
  },
  info: (...message: readonly unknown[]) => {
    write(Effect.logInfo(...message));
  },
  debug: (...message: readonly unknown[]) => {
    write(Effect.logDebug(...message));
  },
  trace: (...message: readonly unknown[]) => {
    write(Effect.logTrace(...message));
  },
};
