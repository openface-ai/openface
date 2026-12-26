// Run with node --test scripts/test-seeder-dashboard.cjs. No browser dependencies.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");
const fs = require("node:fs");
const path = require("node:path");
const events = {};
class Element {}
const tip = { hidden: true };
const ctx = vm.createContext({
  document: {
    addEventListener(name, fn) {
      events[name] = fn;
    },
  },
  Element,
  $: () => tip,
  esc: (s) => String(s).replaceAll("<", "&lt;"),
});
vm.runInContext(
  fs.readFileSync(
    path.join(__dirname, "../pkg/seeder/dashboard/insights.js"),
    "utf8",
  ),
  ctx,
);

test("tooltip events ignore non-elements and inherited help keys", () => {
  events.mouseover({ target: null });
  events.mouseout({ target: {} });
  const target = Object.assign(new Element(), {
    dataset: { help: "constructor" },
    closest() {
      return this;
    },
  });
  events.click({ target });
  assert.equal(tip.hidden, true);
});
test("dismissing a focused hint releases refresh without disturbing other controls", () => {
  const content = { contains: () => true };
  const target = Object.assign(new Element(), {
    dataset: { help: "Upload" },
    matches: (selector) => selector === ".info",
  });
  for (const dismiss of [
    () => events.mouseout({ target }),
    () => events.scroll(),
    () => events.keydown({ key: "Escape" }),
  ]) {
    tip.hidden = false;
    assert.equal(ctx.contentBusy(content, target), true);
    dismiss();
    assert.equal(ctx.contentBusy(content, target), false);
    assert.equal(ctx.contentBusy(content, { matches: () => false }), true);
  }
});
test("CSV protects leading control characters and formulas and escapes quotes", () => {
  for (const input of ["\ttext", "\rtext", " =1", "+1", "-1", "@name"])
    assert.equal(ctx.csvCell(input), "\"'" + input + '"');
  assert.equal(ctx.csvCell(-1), '"-1"');
  assert.equal(ctx.csvCell('a"b'), '"a""b"');
});
test("invalid or missing peaks use a safe scale", () => {
  for (const value of [undefined, NaN, Infinity, -Infinity, -1, 0])
    assert.deepEqual([...ctx.chartScale(value).ticks], [1, 0]);
});
test("metric hints include a definition and an example", () => {
  for (const [name, pair] of Object.entries(vm.runInContext("help", ctx))) {
    assert.ok(pair[0] && pair[1], name);
    assert.ok(ctx.hint(name).includes("aria-label"), name);
  }
  assert.equal(ctx.hint("constructor"), "");
});

test("chart scales cover the peak with uniform intervals and a zero baseline", () => {
  for (const peak of [
    0,
    0.003,
    0.5,
    7,
    120,
    15500,
    3.14e12,
    Number.MAX_VALUE,
  ]) {
    const { max, ticks } = ctx.chartScale(peak);
    assert.ok(max >= peak && max > 0);
    assert.equal(ticks[0], max);
    assert.equal(ticks.at(-1), 0);
    assert.ok(ticks.length >= 2 && ticks.length <= 5);
    const step = max / (ticks.length - 1);
    for (let i = 1; i < ticks.length; i++)
      assert.ok(Math.abs(ticks[i - 1] - ticks[i] - step) < step * 1e-9);
  }
});
test("count charts never label fractional samples", () => {
  for (let peak = 0; peak <= 100; peak++) {
    const { ticks, max } = ctx.chartScale(peak, true);
    assert.ok(ticks.every(Number.isInteger));
    assert.ok(max >= peak && ticks.length <= 5);
  }
});
