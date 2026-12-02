package readren.common

import java.util.concurrent.{Executor, Executors}
import scala.util.control.NonFatal

/** Shared daemon executor and off-caller dispatch helpers for blocking I/O operations such as file unlinking, file channel lifecycle/chunk I/O, socket lifecycle calls, and DNS resolution.\
 * Callers running on a single-threaded `Doer` (`sequencer`) or on shared NIO.2 `AsynchronousChannelGroup` socket completion threads must offload blocking I/O through [[BlockingIoExecutor]] to uphold both the "Never Block the Sequencer" and "Never Block NIO.2 Socket Threads" invariants.
 *
 * Dispatch methods are separated by category of work and failure semantics:
 *  - [[executeAlways]]: mandatory cleanup and teardown tasks that must execute off the calling thread even if a caller-supplied preferred executor rejects submission, falling back to [[Default]].
 *  - [[executeStrictly]]: forward-progress blocking I/O that must run strictly on the required executor without silent fallback, propagating or reporting submission failures explicitly.
 *  - [[tryExecute]]: droppable periodic maintenance (such as watchdog sweeps) that may safely be skipped if the required executor rejects submission. */
object BlockingIoExecutor {

	/** Shared, always-alive daemon Java 21 virtual-thread [[Executor]] used as the default target for blocking I/O offloads.\
	 * Exposed strictly as [[Executor]] rather than [[java.util.concurrent.ExecutorService]] so callers cannot shut down the shared instance. */
	val Default: Executor = Executors.newThreadPerTaskExecutor(
		Thread.ofVirtual().name("matrix-blocking-io-", 0L).factory()
	)

	/** Dispatches mandatory cleanup or teardown `task` to `preferredExecutor`, falling back to [[Default]] if `preferredExecutor` rejects or fails submission so the calling thread never blocks and resources are never leaked.
	 * @param preferredExecutor the preferred [[Executor]] to try first when dispatching `task`.
	 * @param task the mandatory cleanup runnable to execute off the calling thread. */
	def executeAlways(preferredExecutor: Executor, task: Runnable): Unit = {
		// Default is an un-closable newThreadPerTaskExecutor virtual-thread executor exposed strictly as Executor, so no secondary fallback tier is needed.
		if preferredExecutor eq Default then Default.execute(task)
		else {
			try preferredExecutor.execute(task)
			catch {
				// Preferred executor rejected or failed submission; fall back to always-alive Default so cleanup never leaks resources or blocks the caller.
				case NonFatal(_) => Default.execute(task)
			}
		}
	}

	/** Convenience overload of [[executeAlways]] accepting a by-name task block.
	 * @param preferredExecutor the preferred [[Executor]] to try first when dispatching `task`.
	 * @param task the mandatory cleanup computation to execute off the calling thread. */
	inline def executeAlways(preferredExecutor: Executor)(inline task: => Unit): Unit =
		executeAlways(preferredExecutor, () => task)

	/** Dispatches forward-progress blocking I/O `task` strictly onto `requiredExecutor` without falling back to [[Default]], propagating any submission failure directly to the caller.
	 * @param requiredExecutor the [[Executor]] that must execute `task`.
	 * @param task the forward-progress runnable to execute. */
	inline def executeStrictly(requiredExecutor: Executor, task: Runnable): Unit =
		requiredExecutor.execute(task)

	/** Dispatches forward-progress blocking I/O `task` strictly onto `requiredExecutor` without falling back to [[Default]], invoking `onSubmissionFailure` inline if submission throws a non-fatal exception.
	 * @param requiredExecutor the [[Executor]] that must execute `task`.
	 * @param task the forward-progress runnable to execute.
	 * @param onSubmissionFailure handler invoked inline with the non-fatal submission exception to roll back state or fail waiting operations without bypassing `requiredExecutor`. */
	inline def executeStrictly(requiredExecutor: Executor, task: Runnable)(inline onSubmissionFailure: Throwable => Unit): Unit = {
		// Inline avoids allocating a closure for onSubmissionFailure on the hot I/O path while enforcing explicit rollback/failure handling without bypassing requiredExecutor.
		try requiredExecutor.execute(task)
		catch {
			case NonFatal(cause) => onSubmissionFailure(cause)
		}
	}

	/** Attempts to dispatch droppable periodic maintenance `task` onto `requiredExecutor` without falling back to [[Default]], returning whether the executor accepted `task`.
	 * @param requiredExecutor the [[Executor]] that must execute `task` if accepted.
	 * @param task the droppable maintenance runnable to attempt.
	 * @return `true` if `requiredExecutor` accepted `task`, or `false` if submission failed with a non-fatal exception. */
	def tryExecute(requiredExecutor: Executor, task: Runnable): Boolean = {
		try {
			requiredExecutor.execute(task)
			true
		} catch {
			case NonFatal(_) => false
		}
	}

	/** Convenience overload of [[tryExecute]] accepting a by-name task block.
	 * @param requiredExecutor the [[Executor]] that must execute `task` if accepted.
	 * @param task the droppable maintenance computation to attempt.
	 * @return `true` if `requiredExecutor` accepted `task`, or `false` if submission failed with a non-fatal exception. */
	inline def tryExecute(requiredExecutor: Executor)(inline task: => Unit): Boolean =
		tryExecute(requiredExecutor, () => task)
}
