// What the stream's mouse and keyboard events mean for the computer, apart from the page, so that
// ui/tests/input.mjs can check it.

// MouseEvent.buttons bits, and Moonlight's button numbers.
const MOUSE_BUTTONS = [[1, 1], [2, 3], [4, 2], [8, 4], [16, 5]];

/// The buttons that changed between two values of MouseEvent.buttons.
export function mouseButtonChanges(before, after) {
  return MOUSE_BUTTONS
    .filter(([bit]) => (before ^ after) & bit)
    .map(([bit, button]) => ({ button, down: (after & bit) !== 0 }));
}
