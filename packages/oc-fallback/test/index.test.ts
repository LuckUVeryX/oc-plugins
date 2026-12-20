import { expect, it } from "bun:test";

import { Model } from "@opencode/plugin/effect";

import { makeFallbacks } from "../src/index.ts";

const primary = Model.Ref.parse("a/b");
const limit = "provider.free-limit";

it("only switches for the latest primary model in the same session", () => {
  const fallbacks = makeFallbacks({ "a/b": "c/d", "a/other": "c/other", "other/b": "x/y" });
  fallbacks.record("one", "primary", primary);
  expect(fallbacks.forRetry("two", limit, primary)).toBeUndefined();
  for (const name of ["a/other", "other/b", "a/unmapped"]) {
    const latest = Model.Ref.parse(name);
    fallbacks.record("two", "primary", primary);
    fallbacks.record("two", "primary", latest);
    expect(fallbacks.forRetry("two", limit, primary)).toBeUndefined();
  }
  expect(fallbacks.forRetry("two", limit, Model.Ref.parse("a/unmapped"))).toBeUndefined();
  expect(fallbacks.forRetry("one", limit, primary)).toEqual(Model.Ref.parse("c/d"));
});

it("clears a previous primary request on any non-primary request", () => {
  const fallbacks = makeFallbacks({ "a/b": "c/d" });
  for (const kind of ["compaction", "title", "generate"] as const) {
    fallbacks.record("one", "primary", primary);
    fallbacks.record("one", kind, primary);
    expect(fallbacks.forRetry("one", limit, primary)).toBeUndefined();
  }
});

it("switches only on the exact provider.free-limit error", () => {
  const fallbacks = makeFallbacks({ "a/b": "c/d" });
  fallbacks.record("one", "primary", primary);
  for (const error of [
    "provider.quota",
    "provider.rate-limit",
    "provider.budget-limit",
    "unknown",
  ]) {
    expect(fallbacks.forRetry("one", error, primary)).toBeUndefined();
  }
});

it("ignores configured variants and carries the failed model's variant unchanged", () => {
  const fallbacks = makeFallbacks({ "a/b#default": "c/d#high" });
  for (const suffix of ["", "#default", "#high", "#max"]) {
    const model = Model.Ref.parse(`a/b${suffix}`);
    fallbacks.record("one", "primary", model);
    expect(fallbacks.forRetry("one", limit, model)).toStrictEqual(Model.Ref.parse(`c/d${suffix}`));
  }
});
