use std::collections::BTreeSet;

use ferriscope::InputEvent as SeatEvent;

/// What the client holds of the compositor's seat: keys, mouse buttons, fingers and the pen.
#[derive(Default)]
pub(super) struct HeldInput {
	keys: BTreeSet<u32>,
	buttons: BTreeSet<u32>,
	fingers: BTreeSet<u32>,
	pen: bool,
}

impl HeldInput {
	pub fn track(&mut self, event: &SeatEvent) {
		match event {
			SeatEvent::Key { code, pressed } => set(&mut self.keys, *code, *pressed),
			SeatEvent::PointerButton { code, pressed } => set(&mut self.buttons, *code, *pressed),
			SeatEvent::TouchDown { slot, .. } => set(&mut self.fingers, *slot, true),
			SeatEvent::TouchUp { slot } => set(&mut self.fingers, *slot, false),
			SeatEvent::TouchCancel => self.fingers.clear(),
			SeatEvent::Pen(_) => self.pen = true,
			SeatEvent::PenLeave => self.pen = false,
			_ => (),
		}
	}

	/// The events that release everything. Touches are cancelled rather than lifted, because a
	/// lifted finger clicks.
	pub fn release(&mut self) -> Vec<SeatEvent> {
		let held = std::mem::take(self);
		let keys = held
			.keys
			.into_iter()
			.map(|code| SeatEvent::Key { code, pressed: false });
		let buttons = held
			.buttons
			.into_iter()
			.map(|code| SeatEvent::PointerButton { code, pressed: false });
		let mut events: Vec<SeatEvent> = keys.chain(buttons).collect();
		if !held.fingers.is_empty() {
			events.extend([SeatEvent::TouchCancel, SeatEvent::TouchFrame]);
		}
		if held.pen {
			events.push(SeatEvent::PenLeave);
		}
		events
	}

	#[cfg(test)]
	pub fn is_empty(&self) -> bool {
		self.keys.is_empty() && self.buttons.is_empty() && self.fingers.is_empty() && !self.pen
	}
}

fn set(held: &mut BTreeSet<u32>, id: u32, down: bool) {
	if down {
		held.insert(id);
	} else {
		held.remove(&id);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn everything_held_is_released_once() {
		let mut held = HeldInput::default();
		let key = |code, pressed| SeatEvent::Key { code, pressed };
		let button = |code, pressed| SeatEvent::PointerButton { code, pressed };
		for event in [
			key(30, true),
			key(30, true),
			key(42, true),
			key(31, true),
			key(31, false),
			button(0x110, true),
			button(0x111, true),
			button(0x111, false),
			SeatEvent::TouchDown {
				slot: 0,
				x: 1.0,
				y: 1.0,
			},
			SeatEvent::TouchDown {
				slot: 1,
				x: 1.0,
				y: 1.0,
			},
			SeatEvent::TouchUp { slot: 0 },
		] {
			held.track(&event);
		}
		assert_eq!(
			held.release(),
			[
				key(30, false),
				key(42, false),
				button(0x110, false),
				SeatEvent::TouchCancel,
				SeatEvent::TouchFrame
			]
		);
		assert_eq!(held.release(), []);
	}
}
