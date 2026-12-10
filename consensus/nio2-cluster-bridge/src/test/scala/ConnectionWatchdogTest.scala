package readren.consensus
package nio2

import munit.FunSuite
import readren.nexus.cluster.channel.ChannelIoWatchdogMonitor

import java.io.Closeable
import java.net.SocketAddress
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousCloseException, AsynchronousSocketChannel, CompletionHandler}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{CountDownLatch, Executor, Future as JFuture, RejectedExecutionException, TimeUnit, TimeoutException}
import scala.collection.mutable

class ConnectionWatchdogTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	/** Minimal stub [[AsynchronousSocketChannel]] tracking close counts and rejecting inline closes on `sequencer`. */
	private final class StubSocketChannel(
		forbidClosePredicate: () => Boolean = () => false,
		onClose: () => Unit = () => ()
	) extends AsynchronousSocketChannel(null) {
		val closeCount = new AtomicInteger(0)
		val closedOnForbiddenThread = new AtomicBoolean(false)

		override def close(): Unit = {
			if forbidClosePredicate() then closedOnForbiddenThread.set(true)
			closeCount.incrementAndGet()
			onClose()
		}
		override def isOpen: Boolean = closeCount.get() == 0
		override def bind(local: SocketAddress): AsynchronousSocketChannel = throw new UnsupportedOperationException
		override def setOption[T](name: java.net.SocketOption[T], value: T): AsynchronousSocketChannel = throw new UnsupportedOperationException
		override def getOption[T](name: java.net.SocketOption[T]): T = throw new UnsupportedOperationException
		override def supportedOptions(): java.util.Set[java.net.SocketOption[?]] = java.util.Collections.emptySet()
		override def shutdownInput(): AsynchronousSocketChannel = throw new UnsupportedOperationException
		override def shutdownOutput(): AsynchronousSocketChannel = throw new UnsupportedOperationException
		override def getRemoteAddress: SocketAddress = throw new UnsupportedOperationException
		override def getLocalAddress: SocketAddress = throw new UnsupportedOperationException
		override def connect[A](remote: SocketAddress, attachment: A, handler: CompletionHandler[Void, ? >: A]): Unit = throw new UnsupportedOperationException
		override def connect(remote: SocketAddress): JFuture[Void] = throw new UnsupportedOperationException
		override def read[A](dst: ByteBuffer, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Unit = throw new UnsupportedOperationException
		override def read(dst: ByteBuffer): JFuture[Integer] = throw new UnsupportedOperationException
		override def read[A](dsts: Array[ByteBuffer], offset: Int, length: Int, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[java.lang.Long, ? >: A]): Unit = throw new UnsupportedOperationException
		override def write[A](src: ByteBuffer, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Unit = throw new UnsupportedOperationException
		override def write(src: ByteBuffer): JFuture[Integer] = throw new UnsupportedOperationException
		override def write[A](srcs: Array[ByteBuffer], offset: Int, length: Int, timeout: Long, unit: TimeUnit, attachment: A, handler: CompletionHandler[java.lang.Long, ? >: A]): Unit = throw new UnsupportedOperationException
	}

	test("timeoutToTicks enforces ceil(timeoutMs / tickMs) + 1 lower bound") {
		assertEquals(ConnectionWatchdog.timeoutToTicks(1L, 250L), 2L)
		assertEquals(ConnectionWatchdog.timeoutToTicks(250L, 250L), 2L)
		assertEquals(ConnectionWatchdog.timeoutToTicks(251L, 250L), 3L)
		assertEquals(ConnectionWatchdog.timeoutToTicks(2000L, 250L), 9L)
	}

	testWithSchedulingProvider("PendingHandshake expiration fires once off sequencer and tryComplete prevents duplicate firing") { provider =>
		val sequencer = provider.provide("watchdog-handshake")
		val bridgeConfig = ClusterBridgeConfig(connectTimeout = 60L, watchdogTickInterval = 20L)
		val offSequencerExecutor: Executor = task => Thread.ofVirtual().start(() => task.run())
		val bridgeClosed = new AtomicBoolean(false)
		val watchdog = new ConnectionWatchdog(sequencer, bridgeConfig, offSequencerExecutor, () => bridgeClosed.get(), _ => ())

		val timedOutLatch = new CountDownLatch(1)
		val timeoutCount = new AtomicInteger(0)
		val timeoutChannel = new StubSocketChannel(() => sequencer.isInSequence)
		val completedChannel = new StubSocketChannel(() => sequencer.isInSequence)

		var expiredHandshake: watchdog.PendingHandshake | Null = null
		var completedHandshake: watchdog.PendingHandshake | Null = null

		sequencer.run {
			watchdog.ensureStarted()
			expiredHandshake = watchdog.registerHandshake(
				timeoutChannel,
				_ => {
					timeoutCount.incrementAndGet()
					timedOutLatch.countDown()
				}
			)
			completedHandshake = watchdog.registerHandshake(
				completedChannel,
				_ => {
					timeoutCount.incrementAndGet()
				}
			)
			assert(completedHandshake.nn.tryComplete())
			assert(!completedHandshake.nn.tryComplete())
		}

		val completed = timedOutLatch.await(3, TimeUnit.SECONDS)
		if !completed then {
			val hs = expiredHandshake.nn
			fail(s"Expected PendingHandshake timeout callback; currentTick=${watchdog.currentTick}, expiredState=${hs.currentState}, connectTimeoutTicks=${watchdog.connectTimeoutTicks}, deadlineTick=${hs.deadlineTick}")
		}
		assertEquals(timeoutCount.get(), 1)
		assert(!expiredHandshake.nn.tryComplete(), "Expired handshake must reject subsequent tryComplete")
		assertEquals(timeoutChannel.closeCount.get(), 1)
		assert(!timeoutChannel.closedOnForbiddenThread.get(), "Watchdog must never close sockets on sequencer")
		assertEquals(completedChannel.closeCount.get(), 0)

		val shutdownDone = new CountDownLatch(1)
		sequencer.run {
			bridgeClosed.set(true)
			val socketsToClose = mutable.ArrayBuffer[Closeable]()
			watchdog.stopAndCollectHandshakeChannels(socketsToClose)
			assertEquals(socketsToClose.length, 0)
			shutdownDone.countDown()
		}
		assert(shutdownDone.await(2, TimeUnit.SECONDS))
	}

	testWithSchedulingProvider("sweepInFlight gate recovers after RejectedExecutionException and expires stalled peer and client channels") { provider =>
		val sequencer = provider.provide("watchdog-sweep")
		val bridgeConfig = ClusterBridgeConfig(receiverTimeout = 40L, writeTimeout = 40L, watchdogTickInterval = 20L)
		val rejectFirst = new AtomicBoolean(true)
		val rejectedOnce = new CountDownLatch(1)
		val executor: Executor = task => {
			if rejectFirst.compareAndSet(true, false) then {
				rejectedOnce.countDown()
				throw new RejectedExecutionException("simulated overload")
			} else {
				Thread.ofVirtual().start(() => task.run())
			}
		}
		val bridgeClosed = new AtomicBoolean(false)
		val watchdog = new ConnectionWatchdog(sequencer, bridgeConfig, executor, () => bridgeClosed.get(), _ => ())

		// Obtain monitors wired to the watchdog's internal clock without bypassing encapsulation.
		val peerMonitorHandshake = watchdog.registerHandshake(null, _ => ())
		assert(peerMonitorHandshake.tryComplete())
		val peerMonitor = peerMonitorHandshake.watchdogMonitor

		val clientMonitorHandshake = watchdog.registerHandshake(null, _ => ())
		assert(clientMonitorHandshake.tryComplete())
		val clientMonitor = clientMonitorHandshake.watchdogMonitor

		val peerClosed = new CountDownLatch(1)
		val clientClosed = new CountDownLatch(1)
		val peerChannel = new StubSocketChannel(() => sequencer.isInSequence, () => peerClosed.countDown())
		val clientChannel = new StubSocketChannel(() => sequencer.isInSequence, () => clientClosed.countDown())

		peerMonitor.onSocketReadStarted()
		clientMonitor.onSocketWriteStarted()

		watchdog.trackPeerTransport(new WatchedSocketChannel {
			override def channel: AsynchronousSocketChannel = peerChannel
			override def watchdogMonitor: ChannelIoWatchdogMonitor = peerMonitor
		})
		watchdog.trackClientChannel(new WatchedSocketChannel {
			override def channel: AsynchronousSocketChannel = clientChannel
			override def watchdogMonitor: ChannelIoWatchdogMonitor = clientMonitor
		})

		sequencer.run {
			watchdog.ensureStarted()
		}

		assert(rejectedOnce.await(2, TimeUnit.SECONDS), "Expected initial sweep rejection")
		assert(peerClosed.await(3, TimeUnit.SECONDS), "Peer channel should be closed after sweepInFlight recovers")
		assert(clientClosed.await(3, TimeUnit.SECONDS), "Client channel should be closed after sweepInFlight recovers")
		assert(!peerChannel.closedOnForbiddenThread.get())
		assert(!clientChannel.closedOnForbiddenThread.get())
		assert(peerMonitor.externalReadTerminationCause().isDefined)
		assert(clientMonitor.onSocketWriteFailed(new AsynchronousCloseException()).isInstanceOf[TimeoutException])

		val shutdownDone = new CountDownLatch(1)
		sequencer.run {
			bridgeClosed.set(true)
			watchdog.stopAndCollectHandshakeChannels(mutable.ArrayBuffer[Closeable]())
			shutdownDone.countDown()
		}
		assert(shutdownDone.await(2, TimeUnit.SECONDS))
	}

	testWithSchedulingProvider("stopAndCollectHandshakeChannels collects active handshake sockets without closing inline on sequencer") { provider =>
		val sequencer = provider.provide("watchdog-shutdown")
		val bridgeConfig = ClusterBridgeConfig(connectTimeout = 5000L, watchdogTickInterval = 250L)
		val offSequencerExecutor: Executor = task => Thread.ofVirtual().start(() => task.run())
		val bridgeClosed = new AtomicBoolean(false)
		val watchdog = new ConnectionWatchdog(sequencer, bridgeConfig, offSequencerExecutor, () => bridgeClosed.get(), _ => ())
		val openChannel = new StubSocketChannel(() => sequencer.isInSequence)

		val done = new CountDownLatch(1)
		sequencer.run {
			watchdog.ensureStarted()
			watchdog.registerHandshake(openChannel, _ => ())

			bridgeClosed.set(true)
			val socketsToClose = mutable.ArrayBuffer[Closeable]()
			watchdog.stopAndCollectHandshakeChannels(socketsToClose)
			assertEquals(socketsToClose.toSeq, Seq(openChannel))
			assertEquals(openChannel.closeCount.get(), 0)
			done.countDown()
		}
		assert(done.await(2, TimeUnit.SECONDS))
	}
}
