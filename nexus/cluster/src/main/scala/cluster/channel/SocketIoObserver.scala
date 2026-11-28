package readren.nexus
package cluster.channel

import readren.common.Maybe

/** Connection-scoped observer notified of physical [[java.nio.channels.AsynchronousSocketChannel]] read lifecycle events by [[Receiver]].\
 * Allows external watchdog components (such as [[ChannelIoWatchdogMonitor]]) to track active read progress and translate externally triggered close exceptions without coupling [[Receiver]] to [[CoarseClock]] or timeout logic. */
trait SocketReadObserver {

	/** Invoked immediately before arming a physical [[java.nio.channels.AsynchronousSocketChannel.read]]. */
	def onSocketReadStarted(): Unit

	/** Invoked immediately upon physical socket read completion (positive byte count or EOF). */
	def onSocketReadCompleted(): Unit

	/** Invoked strictly once upon physical socket read failure or synchronous read exception.\
	 * Implementations clear active read state and return either `cause` unchanged or an externally supplied failure (such as a watchdog [[java.util.concurrent.TimeoutException]]).
	 * @param cause the exception reported by [[java.nio.channels.AsynchronousSocketChannel.read]].
	 * @return the [[Throwable]] to record inside [[Receiver.ReceptionFailure]]. */
	def onSocketReadFailed(cause: Throwable): Throwable

	/** Returns an optional externally recorded termination cause (such as a watchdog [[java.util.concurrent.TimeoutException]]) when a physical socket read ends with EOF (`-1`) due to local socket closure, or [[Maybe.empty]] for normal peer EOF.
	 * @return the external termination [[Throwable]] if present, otherwise [[Maybe.empty]]. */
	def externalReadTerminationCause(): Maybe[Throwable]
}

object SocketReadObserver {

	/** Shared zero-overhead [[SocketReadObserver]] performing no tracking and returning failures and EOF untranslated. */
	object NoOp extends SocketReadObserver {
		override def onSocketReadStarted(): Unit = ()
		override def onSocketReadCompleted(): Unit = ()
		override def onSocketReadFailed(cause: Throwable): Throwable = cause
		override def externalReadTerminationCause(): Maybe[Throwable] = Maybe.empty
	}
}

/** Connection-scoped observer notified of physical [[java.nio.channels.AsynchronousSocketChannel]] write lifecycle events by [[PipelinedTransmitter]] and [[Transmitter]].\
 * Allows external watchdog components (such as [[ChannelIoWatchdogMonitor]]) to track active write stalls and outbound progress without coupling transmitters to [[CoarseClock]] or timeout logic. */
trait SocketWriteObserver {

	/** Invoked immediately before initiating a physical [[java.nio.channels.AsynchronousSocketChannel.write]]. */
	def onSocketWriteStarted(): Unit

	/** Invoked immediately upon successful physical socket write completion. */
	def onSocketWriteCompleted(): Unit

	/** Invoked strictly once upon physical socket write failure or synchronous write exception.\
	 * Implementations clear active write state without advancing completion progress and return either `cause` unchanged or an externally supplied failure (such as a watchdog [[java.util.concurrent.TimeoutException]]).
	 * @param cause the exception reported by [[java.nio.channels.AsynchronousSocketChannel.write]].
	 * @return the [[Throwable]] to record inside a transmission failure report. */
	def onSocketWriteFailed(cause: Throwable): Throwable
}

object SocketWriteObserver {

	/** Shared zero-overhead [[SocketWriteObserver]] performing no tracking and returning failures untranslated. */
	object NoOp extends SocketWriteObserver {
		override def onSocketWriteStarted(): Unit = ()
		override def onSocketWriteCompleted(): Unit = ()
		override def onSocketWriteFailed(cause: Throwable): Throwable = cause
	}
}
