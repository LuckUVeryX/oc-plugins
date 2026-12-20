import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { Schema } from "effect";
import { expect, test } from "vitest";

import { environment, session, socketExists, toolNames, waitFor } from "./support.ts";

const main = fileURLToPath(new URL("../../src/main.ts", import.meta.url));

const Events = Schema.toStandardSchemaV1(
  Schema.Struct({ events: Schema.Array(Schema.Struct({ name: Schema.String })) }),
);

const directory = (root: string) => join(root, "run");

// A proxy retries connect until the hub socket appears. The hub may accept that
// connection before its listen callback runs, so a connection made on arrival
// must still end in initialize.
const connectOnArrival = (path: string) =>
  new Promise<net.Socket>((resolve, reject) => {
    const deadline = Date.now() + 10_000;
    const attempt = () => {
      const socket = net.connect({ path });
      socket.once("connect", () => resolve(socket));
      socket.once("error", () => {
        socket.destroy();
        if (Date.now() > deadline) reject(new Error(`no hub answered at ${path}`));
        else setImmediate(attempt);
      });
    };
    attempt();
  });

const lines = (socket: net.Socket) => {
  let buffered = "";
  const waiters: Array<(line: string) => void> = [];
  socket.setEncoding("utf8");
  socket.on("data", (chunk: string) => {
    buffered += chunk;
    while (true) {
      const end = buffered.indexOf("\n");
      if (end < 0) return;
      const line = buffered.slice(0, end);
      buffered = buffered.slice(end + 1);
      waiters.shift()?.(line);
    }
  });
  return () =>
    new Promise<string>((resolve, reject) => {
      const end = buffered.indexOf("\n");
      if (end >= 0) {
        const line = buffered.slice(0, end);
        buffered = buffered.slice(end + 1);
        resolve(line);
        return;
      }
      const timer = setTimeout(() => reject(new Error("no line within 5000 ms")), 5_000);
      waiters.push((line) => {
        clearTimeout(timer);
        resolve(line);
      });
    });
};

const hello = '{"harness":"opencode","version":"0.0.0"}';

const initializeOnArrival = async (path: string) => {
  const socket = await connectOnArrival(path);
  const next = lines(socket);
  try {
    const responses = Promise.all([next(), next()]);
    socket.write(
      hello.padEnd(512) +
        "\n" +
        JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "initialize",
          params: {
            protocolVersion: "2025-11-25",
            capabilities: {},
            clientInfo: { name: "cold-start", version: "0" },
          },
        }) +
        "\n",
    );
    const [first, second] = await responses;
    const reply: unknown = JSON.parse(first);
    const message: unknown = JSON.parse(second);
    return { reply, message };
  } finally {
    socket.destroy();
  }
};

const cleanup = async (root: string) => {
  await waitFor(() => !socketExists(root));
  rmSync(root, { recursive: true, force: true });
};

test("concurrent proxies share one private hub until both clients close", async () => {
  const root = mkdtempSync(join(tmpdir(), "events-hub-test-"));
  try {
    const [{ client: opencode }, { client: claude }] = await Promise.all([
      session(main, root, "opencode"),
      session(main, root, "claude"),
    ]);
    try {
      expect(socketExists(root)).toBe(true);
      expect(statSync(directory(root)).mode & 0o777).toBe(0o700);
      const log = readFileSync(join(root, "state", "hub.log"), "utf8");
      expect(log.split("\n").filter((line) => line.includes(": listening at "))).toHaveLength(1);
      const native = await toolNames(opencode);
      expect(native).not.toContain("watch");
      expect(native).not.toContain("list_events");
      expect(native).toContain("gitlab_get");
      expect(native).not.toContainEqual(expect.stringMatching(/^(lark|codemagic)_/));
      expect(await toolNames(claude)).toEqual(expect.arrayContaining(["watch", "list_events"]));
      const events = await opencode.request({ method: "events/list", params: {} }, Events);
      const names = events.events.map((event) => event.name);
      expect(names).toContain("gitlab.ciPipelineStatusesUpdated");
      expect(names).not.toContainEqual(expect.stringMatching(/^(lark|codemagic)\./));
    } finally {
      await Promise.all([opencode.close(), claude.close()]);
    }
    expect(await waitFor(() => !socketExists(root))).toBe(true);
  } finally {
    await cleanup(root);
  }
}, 30_000);

test("an oversized hello closes only the offending connection", async () => {
  const root = mkdtempSync(join(tmpdir(), "events-hub-test-"));
  try {
    const { client } = await session(main, root, "claude");
    try {
      const socket = net.connect({ path: join(directory(root), "hub.sock") });
      try {
        await new Promise<void>((resolve, reject) => {
          socket.once("error", reject);
          socket.once("data", () => reject(new Error("hub replied to an oversized hello")));
          socket.once("close", () => resolve());
          socket.write(hello.padEnd(513) + "\n");
        });
      } finally {
        socket.destroy();
      }
      expect(await toolNames(client)).toContain("watch");
    } finally {
      await client.close();
    }
  } finally {
    await cleanup(root);
  }
}, 30_000);

test("a hello-less connection does not keep an unserved hub alive", async () => {
  const root = mkdtempSync(join(tmpdir(), "events-hub-test-"));
  try {
    const proxy = spawn(process.execPath, [main, "opencode"], {
      env: environment(root),
      stdio: ["pipe", "ignore", "ignore"],
    });
    const pid = proxy.pid;
    if (pid === undefined) throw new Error("proxy did not start");
    expect(await waitFor(() => socketExists(root))).toBe(true);

    const socket = net.connect({ path: join(directory(root), "hub.sock") });
    await new Promise<void>((resolve, reject) => {
      socket.once("connect", () => resolve());
      socket.once("error", reject);
    });
    process.kill(pid, "SIGKILL");
    expect(await waitFor(() => !socketExists(root), 15_000)).toBe(true);
    socket.destroy();
  } finally {
    await cleanup(root);
  }
}, 30_000);

test("a connection on startup sees GitLab with only a glab login", async () => {
  const root = mkdtempSync(join(tmpdir(), "events-hub-test-"));
  writeFileSync(join(root, "glab"), "#!/bin/sh\necho offline\n", { mode: 0o700 });
  const hub = spawn(process.execPath, [main, "hub"], {
    env: { ...environment(root), GITLAB_TOKEN: "", PATH: root },
    stdio: "ignore",
  });
  try {
    const { reply, message } = await initializeOnArrival(join(directory(root), "hub.sock"));
    expect(reply).toMatchObject({ status: "accepted" });
    expect(message).toMatchObject({
      result: {
        protocolVersion: "2025-11-25",
        instructions: expect.stringContaining("gitlab_get"),
      },
    });
    expect(message).toMatchObject({
      result: { instructions: expect.not.stringMatching(/lark|codemagic/i) },
    });
  } finally {
    await new Promise<void>((resolve) => {
      if (hub.exitCode !== null) {
        resolve();
        return;
      }
      hub.once("exit", () => resolve());
      hub.kill("SIGKILL");
    });
    rmSync(root, { recursive: true, force: true });
  }
}, 30_000);
