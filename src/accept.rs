//! Accepting connections without giving up on the first error.

use std::time::Duration;

/// How long to wait after a failed accept, so running out of file descriptors does not busy loop.
const RETRY_DELAY: Duration = Duration::from_millis(100);

/// Call `accept` until it succeeds. `server` names the listener in the log.
pub(crate) async fn accept_retrying<T, F>(server: &'static str, mut accept: impl FnMut() -> F) -> T
where
	F: Future<Output = std::io::Result<T>>,
{
	loop {
		match accept().await {
			Ok(accepted) => return accepted,
			Err(e) => {
				tracing::warn!("{server} server failed to accept a connection: {e}");
				tokio::time::sleep(RETRY_DELAY).await;
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_failed_accept_is_tried_again() {
		let mut failures = vec![libc::EMFILE, libc::ECONNABORTED];

		let accepted = accept_retrying("test", || {
			std::future::ready(match failures.pop() {
				Some(code) => Err(std::io::Error::from_raw_os_error(code)),
				None => Ok("connection"),
			})
		})
		.await;

		assert_eq!(accepted, "connection");
	}
}
