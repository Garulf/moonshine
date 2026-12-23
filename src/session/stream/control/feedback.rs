use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

use crate::session::stream::control::ControlMessageType;

/// With this many commands waiting, a new one replaces those that it makes obsolete.
const QUEUE_LENGTH: usize = 32;

/// The feedback that waits for the client.
#[derive(Default)]
struct FeedbackQueue {
	commands: Mutex<VecDeque<FeedbackCommand>>,
	added: Notify,
}

impl FeedbackQueue {
	fn commands(&self) -> MutexGuard<'_, VecDeque<FeedbackCommand>> {
		self.commands.lock().unwrap_or_else(PoisonError::into_inner)
	}
}

pub(crate) fn feedback_channel() -> (FeedbackSender, FeedbackReceiver) {
	let queue = Arc::new(FeedbackQueue::default());
	(FeedbackSender(queue.clone()), FeedbackReceiver(queue))
}

/// Queues feedback without ever blocking: the threads that use it answer the game's force feedback.
#[derive(Clone)]
pub(crate) struct FeedbackSender(Arc<FeedbackQueue>);

impl FeedbackSender {
	pub fn send(&self, command: FeedbackCommand) {
		let mut commands = self.0.commands();
		if commands.len() >= QUEUE_LENGTH {
			commands.retain(|waiting| !command.replaces(waiting));
		}
		commands.push_back(command);
		drop(commands);
		self.0.added.notify_one();
	}
}

pub(crate) struct FeedbackReceiver(Arc<FeedbackQueue>);

impl FeedbackReceiver {
	/// Take all commands that wait, in order.
	pub fn drain(&mut self) -> VecDeque<FeedbackCommand> {
		std::mem::take(&mut *self.0.commands())
	}

	/// Wait until a command waits.
	pub async fn ready(&mut self) {
		while self.0.commands().is_empty() {
			self.0.added.notified().await;
		}
	}

	/// Wait for the next command.
	pub async fn recv(&mut self) -> FeedbackCommand {
		loop {
			self.ready().await;
			if let Some(command) = self.0.commands().pop_front() {
				return command;
			}
		}
	}
}

#[derive(Debug)]
pub(crate) enum FeedbackCommand {
	Rumble(RumbleCommand),
	SetLed(SetLedCommand),
	EnableMotionEvent(EnableMotionEventCommand),
	TriggerEffect(TriggerEffectCommand),
}

impl FeedbackCommand {
	/// Whether a client that gets this command has no use for the earlier one.
	fn replaces(&self, earlier: &FeedbackCommand) -> bool {
		match (self, earlier) {
			(Self::Rumble(new), Self::Rumble(old)) => new.id == old.id,
			(Self::SetLed(new), Self::SetLed(old)) => new.id == old.id,
			(Self::EnableMotionEvent(new), Self::EnableMotionEvent(old)) => {
				new.id == old.id && new.motion_type == old.motion_type
			},
			// The flags tell which triggers the effect is for.
			(Self::TriggerEffect(new), Self::TriggerEffect(old)) => {
				new.id == old.id && old.trigger_event_flags & !new.trigger_event_flags == 0
			},
			_ => false,
		}
	}

	pub fn as_packet(&self) -> Vec<u8> {
		match self {
			FeedbackCommand::Rumble(command) => command.as_packet().to_vec(),
			FeedbackCommand::SetLed(command) => command.as_packet().to_vec(),
			FeedbackCommand::EnableMotionEvent(command) => command.as_packet().to_vec(),
			FeedbackCommand::TriggerEffect(command) => command.as_packet().to_vec(),
		}
	}
}

#[derive(Debug)]
pub(crate) struct RumbleCommand {
	pub id: u16,
	pub low_frequency: u16,
	pub high_frequency: u16,
}

impl RumbleCommand {
	const HEADER_LENGTH: usize =
		std::mem::size_of::<u16>() // Feedback type.
		+ std::mem::size_of::<u16>() // Payload length.
	;
	const PAYLOAD_LENGTH: usize =
		std::mem::size_of::<u32>() // Padding.
		+ std::mem::size_of::<u16>() // ID of the gamepad.
		+ std::mem::size_of::<u16>() // Low frequency.
		+ std::mem::size_of::<u16>() // High frequency.
	;

	pub fn as_packet(&self) -> [u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH] {
		let mut buffer = [0u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH];

		buffer[0..2].copy_from_slice(&(ControlMessageType::RumbleData as u16).to_le_bytes());
		buffer[2..4].copy_from_slice(&(Self::PAYLOAD_LENGTH as u16).to_le_bytes());
		// buffer[4..8].copy_from_slice(&[0, 0, 0, 0]); // Padding.
		buffer[8..10].copy_from_slice(&self.id.to_le_bytes());
		buffer[10..12].copy_from_slice(&self.low_frequency.to_le_bytes());
		buffer[12..14].copy_from_slice(&self.high_frequency.to_le_bytes());

		buffer
	}
}

#[derive(Debug)]
pub(crate) struct SetLedCommand {
	pub id: u16,
	pub rgb: (u8, u8, u8),
}

impl SetLedCommand {
	const HEADER_LENGTH: usize =
		std::mem::size_of::<u16>() // Feedback type.
		+ std::mem::size_of::<u16>() // Payload length.
	;
	const PAYLOAD_LENGTH: usize =
		std::mem::size_of::<u16>() // ID of the gamepad.
		+ 3 * std::mem::size_of::<u8>() // RGB values.
	;

	pub fn as_packet(&self) -> [u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH] {
		let mut buffer = [0u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH];

		buffer[0..2].copy_from_slice(&(ControlMessageType::SetRgbLed as u16).to_le_bytes());
		buffer[2..4].copy_from_slice(&(Self::PAYLOAD_LENGTH as u16).to_le_bytes());
		buffer[4..6].copy_from_slice(&self.id.to_le_bytes());
		buffer[6] = self.rgb.0;
		buffer[7] = self.rgb.1;
		buffer[8] = self.rgb.2;

		buffer
	}
}

#[derive(Debug)]
pub(crate) struct EnableMotionEventCommand {
	pub id: u16,
	pub report_rate: u16,
	pub motion_type: u8,
}

impl EnableMotionEventCommand {
	const HEADER_LENGTH: usize =
		std::mem::size_of::<u16>() // Feedback type.
		+ std::mem::size_of::<u16>() // Payload length.
	;
	const PAYLOAD_LENGTH: usize =
		std::mem::size_of::<u16>() // ID of the gamepad.
		+ std::mem::size_of::<u16>() // Report rate.
		+ std::mem::size_of::<u8>() // Motion type.
	;

	pub fn as_packet(&self) -> [u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH] {
		let mut buffer = [0u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH];

		buffer[0..2].copy_from_slice(&(ControlMessageType::SetMotionEvent as u16).to_le_bytes());
		buffer[2..4].copy_from_slice(&(Self::PAYLOAD_LENGTH as u16).to_le_bytes());
		buffer[4..6].copy_from_slice(&self.id.to_le_bytes());
		buffer[6..8].copy_from_slice(&self.report_rate.to_le_bytes());
		buffer[8] = self.motion_type;

		buffer
	}
}

#[derive(Debug)]
pub(crate) struct TriggerEffectCommand {
	pub id: u16,
	pub trigger_event_flags: u8,
	pub type_left: u8,
	pub type_right: u8,
	pub left: [u8; 10],
	pub right: [u8; 10],
}

impl TriggerEffectCommand {
	const HEADER_LENGTH: usize = std::mem::size_of::<u16>() // Feedback type.
		+ std::mem::size_of::<u16>(); // Payload length.

	const PAYLOAD_LENGTH: usize = std::mem::size_of::<u16>() // ID of the gamepad.
		+ std::mem::size_of::<u8>() // Trigger event flags.
		+ std::mem::size_of::<u8>() // Type left.
		+ std::mem::size_of::<u8>() // Type right.
		+ 10 * std::mem::size_of::<u8>() // Left trigger effect (10 bytes).
		+ 10 * std::mem::size_of::<u8>(); // Right trigger effect (10 bytes).

	pub fn as_packet(&self) -> [u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH] {
		let mut buffer = [0u8; Self::HEADER_LENGTH + Self::PAYLOAD_LENGTH];

		// Write the header.
		buffer[0..2].copy_from_slice(&(ControlMessageType::SetTriggerEffect as u16).to_le_bytes());
		buffer[2..4].copy_from_slice(&(Self::PAYLOAD_LENGTH as u16).to_le_bytes());

		// Write the payload.
		buffer[4..6].copy_from_slice(&self.id.to_le_bytes());
		buffer[6] = self.trigger_event_flags;
		buffer[7] = self.type_left;
		buffer[8] = self.type_right;
		buffer[9..19].copy_from_slice(&self.left);
		buffer[19..29].copy_from_slice(&self.right);

		buffer
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn rumble(id: u16, strength: u16) -> FeedbackCommand {
		FeedbackCommand::Rumble(RumbleCommand {
			id,
			low_frequency: strength,
			high_frequency: strength,
		})
	}

	fn packets(receiver: &mut FeedbackReceiver) -> Vec<Vec<u8>> {
		receiver.drain().iter().map(FeedbackCommand::as_packet).collect()
	}

	/// Nobody reads the queue here, so a sender that waits for room would hang.
	#[test]
	fn a_full_queue_keeps_the_latest_rumble_of_each_pad() {
		let (sender, mut receiver) = feedback_channel();
		sender.send(rumble(1, 0));
		for strength in 1..1000 {
			sender.send(rumble(0, strength));
		}
		sender.send(rumble(0, 0));

		let packets = packets(&mut receiver);
		assert!(packets.len() <= QUEUE_LENGTH);
		assert_eq!(packets.first(), Some(&rumble(1, 0).as_packet()));
		assert_eq!(packets.last(), Some(&rumble(0, 0).as_packet()));
	}

	#[test]
	fn a_short_pulse_is_kept_while_there_is_room() {
		let (sender, mut receiver) = feedback_channel();
		sender.send(rumble(0, 100));
		sender.send(rumble(0, 0));
		assert_eq!(
			packets(&mut receiver),
			[rumble(0, 100).as_packet(), rumble(0, 0).as_packet()]
		);
	}

	#[test]
	fn an_effect_on_one_trigger_does_not_replace_the_other() {
		let effect = |trigger_event_flags| {
			FeedbackCommand::TriggerEffect(TriggerEffectCommand {
				id: 0,
				trigger_event_flags,
				type_left: 0,
				type_right: 0,
				left: [0; 10],
				right: [0; 10],
			})
		};
		assert!(!effect(0x04).replaces(&effect(0x08)));
		assert!(effect(0x0c).replaces(&effect(0x08)));
	}
}
