// Checks how the browser stream reads mouse buttons and held keys (ui/assets/stream-input.js).
// node ui/tests/input.mjs
import assert from "node:assert/strict";
import { mouseButtonChanges } from "../assets/stream-input.js";

const down = button => ({ button, down: true });
const up = button => ({ button, down: false });

// Each button alone: left, right, middle, back and forward.
for (const [bit, button] of [[1, 1], [2, 3], [4, 2], [8, 4], [16, 5]]) {
  assert.deepEqual(mouseButtonChanges(0, bit), [down(button)]);
  assert.deepEqual(mouseButtonChanges(bit, 0), [up(button)]);
}

// Hold right, click left, release right.
assert.deepEqual(mouseButtonChanges(2, 3), [down(1)]);
assert.deepEqual(mouseButtonChanges(3, 2), [up(1)]);
assert.deepEqual(mouseButtonChanges(2, 0), [up(3)]);

// Two changes in one event, no change, and a bit that is no button.
assert.deepEqual(mouseButtonChanges(1, 2), [up(1), down(3)]);
assert.deepEqual(mouseButtonChanges(5, 5), []);
assert.deepEqual(mouseButtonChanges(0, 32), []);

console.log("input: all checks passed");
