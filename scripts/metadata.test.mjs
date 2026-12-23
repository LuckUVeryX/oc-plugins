import { expect, onTestFinished, test } from "bun:test";

import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as String from "effect/String";

const json = Schema.fromJsonString(Schema.Unknown);

const encode = Schema.encodeResult(json);

const decodeJson = Schema.decodeResult(json);

/** @param {string} source */
const decode = (source) => Result.getOrThrow(decodeJson(source));

/** @param {string[]} cmd */
const command = (cmd, input = "") => {
  const result = Bun.spawnSync(cmd, { stdin: Buffer.from(input), stdout: "pipe", stderr: "pipe" });

  if (!result.success) {
    throw new Error(result.stderr.toString());
  }

  return result.stdout.toString();
};

/** @param {string} filename */
const read = (filename) => command(["cat", filename]);

/**
 * @param {string} filename
 * @param {unknown} value
 */
const write = (filename, value) => {
  command(["tee", filename], Result.getOrThrow(encode(value)));
};

const fixture = () => {
  const directory = String.trim(command(["mktemp", "-d", "-t", "oc-plugins-metadata-XXXXXXXX"]));
  onTestFinished(() => {
    command(["rm", "-rf", directory]);
  });
  command(["ln", "-s", `${import.meta.dir}/../node_modules`, `${directory}/node_modules`]);
  command(["mkdir", "-p", `${directory}/scripts`, `${directory}/packages/example`]);
  command([
    "cp",
    `${import.meta.dir}/metadata.mjs`,
    `${import.meta.dir}/test-install.mjs`,
    `${directory}/scripts`,
  ]);
  const root = { name: "root", version: "1.2.3", devDependencies: { effect: "4.1.0" } };

  const pkg = {
    name: "example",
    version: "1.2.3",
    peerDependencies: { effect: "4.1.0" },
  };

  write(`${directory}/package.json`, root);
  const filename = `${directory}/packages/example/package.json`;
  write(filename, pkg);

  /** @param {string} script */
  const spawn = (script, flag = "") => {
    const result = Bun.spawnSync(
      [process.execPath, "--no-install", `scripts/${script}`, ...(flag === "" ? [] : [flag])],
      { cwd: directory, stderr: "pipe", stdout: "pipe" },
    );

    return { status: result.exitCode, stderr: result.stderr.toString() };
  };

  return {
    directory,
    filename,
    pkg,
    run: (flag = "") => spawn("metadata.mjs", flag),
    install: () => spawn("test-install.mjs"),
  };
};

test("rejects an existing package without a manifest", () => {
  const { install: runInstall, filename, run } = fixture();
  command(["rm", filename]);
  const metadata = run();
  expect(metadata.status).toBe(1);
  expect(metadata.stderr).toContain("ENOENT");

  const install = runInstall();

  expect(install.status).toBe(1);
  expect(install.stderr).toContain("ENOENT");
});

test("reports drift without writing, then synchronizes idempotently", () => {
  const { filename, pkg, run } = fixture();
  pkg.version = "0.0.0";
  pkg.peerDependencies.effect = "^4.0.1";
  write(filename, pkg);
  expect(run().status).toBe(1);
  expect(decode(read(filename))).toEqual(pkg);
  expect(run("--write").status).toBe(0);
  const written = read(filename);
  expect(decode(written)).toEqual({
    ...pkg,
    version: "1.2.3",
    peerDependencies: { effect: "4.1.0" },
  });
  expect(run("--write").status).toBe(0);
  expect(read(filename)).toBe(written);
  expect(run().status).toBe(0);
});

test("rejects an unmapped dependency without partially updating the manifest", () => {
  const { filename, pkg, run } = fixture();
  const updated = { ...pkg, version: "0.0.0", dependencies: { missing: "1.0.0" } };
  write(filename, updated);
  const result = run("--write");
  expect(result.status).toBe(1);
  expect(result.stderr).toContain("missing has no root version");
  expect(decode(read(filename))).toEqual(updated);
});

test("accepts a scope only when the package name still matches the directory", () => {
  const { filename, pkg, run } = fixture();
  pkg.name = "@acme/example";
  write(filename, pkg);
  expect(run().status).toBe(0);
  pkg.name = "@acme/other";
  write(filename, pkg);
  const result = run();
  expect(result.status).toBe(1);
  expect(result.stderr).toContain("package name must match its directory");
});

test("rejects non-exact root versions instead of copying ranges into packages", () => {
  const { directory, filename, run } = fixture();
  const original = read(filename);
  write(`${directory}/package.json`, {
    name: "root",
    version: "1.2.3",
    devDependencies: { effect: "^4.1.0" },
  });
  const result = run("--write");
  expect(result.status).toBe(1);
  expect(result.stderr).toContain("effect needs an exact version");
  expect(read(filename)).toBe(original);
});

test("discovers additional packages and synchronizes every dependency group", () => {
  const { directory, run } = fixture();
  const added = `${directory}/packages/another`;
  command(["mkdir", added]);
  write(`${added}/package.json`, {
    name: "another",
    version: "0.0.0",
    dependencies: { effect: "catalog:" },
    peerDependencies: { effect: "workspace:*" },
    devDependencies: { effect: "4.0.1" },
    optionalDependencies: { effect: "^4.0.1" },
  });
  expect(run().status).toBe(1);
  expect(run("--write").status).toBe(0);
  expect(decode(read(`${added}/package.json`))).toEqual({
    name: "another",
    version: "1.2.3",
    dependencies: { effect: "4.1.0" },
    peerDependencies: { effect: "4.1.0" },
    devDependencies: { effect: "4.1.0" },
    optionalDependencies: { effect: "4.1.0" },
  });
});
