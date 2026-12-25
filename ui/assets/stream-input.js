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

// Windows virtual-key codes of Meta, Shift, Control and Alt, left and right.
const MODIFIER_KEYS = new Set([0x5b, 0x5c, 0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5]);

/// The keys of `held` (virtual-key codes) that are not modifiers.
export function heldWithoutModifiers(held) {
  return [...held].filter(vk => !MODIFIER_KEYS.has(vk));
}
