package readren.consensus
package nio2

import ClusterAdminClientSdm.ElectorateChangeOutcome
import munit.FunSuite
import readren.common.{BlockingIoExecutor, Maybe}
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.serialization.CommonSerializers.given
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.SchedulingDoer

import java.net.{InetSocketAddress, SocketAddress}
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, ThreadFactory, TimeUnit, TimeoutException}
import scala.collection.immutable.ListSet
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}
import scala.util.control.NonFatal

class ClusterAdminClientTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	override val munitTimeout: Duration = 30.seconds

	private def readLeaderHint(sequencer: SchedulingDoer)(read: => Maybe[String]): Maybe[String] = {
		val promise = Promise[Maybe[String]]()
		sequencer.run {
			promise.trySuccess(read)
		}
		Await.result(promise.future, 5.seconds)
	}

	/** Minimal 5-codec server-side wire protocol proving 2-codec [[Nio2ClusterAdminClientSdm]] interoperates over loopback TCP without [[ClientCommand]] or [[StateMachineResponse]] codecs on the admin client. */
	private object ServerWireProtocolCdm extends BridgeWireProtocolCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = String
		override type StateMachineResponse = String
		override def discardClientCommand(command: String): Unit = ()
	}
	import ServerWireProtocolCdm.wireProtocol.{clusterWireMessageSerializer, *}

	/** Test [[Nio2ClusterAdminClientSdm]] declaring strictly `ParticipantId = String` and its 2 codecs. */
	private final class TestAdminClientSdm(
		override val sequencer: SchedulingDoer,
		addressLookup: String => SocketAddress,
		override val clientConfig: Nio2ClusterAdminClientSdm.Config = Nio2ClusterAdminClientSdm.Config.Default
	) extends Nio2ClusterAdminClientSdm {
		override type ParticipantId = String
		override def contactAddressOf(id: String): SocketAddress = addressLookup(id)
	}

	/** Scriptable NIO.2 fake participant handling [[SubmitElectorateChange]] over [[BridgeWireProtocol]]. */
	private final class ScriptedAdminParticipantServer(
		val participantId: String,
		group: AsynchronousChannelGroup,
		handler: (ElectorateChangeRequestId, Set[String], AsynchronousSocketChannel) => Maybe[ElectorateChangeResponse[String]]
	) {
		val receivedRequests: CopyOnWriteArrayList[(ElectorateChangeRequestId, Set[String])] = new CopyOnWriteArrayList()
		private val openChannels: CopyOnWriteArrayList[AsynchronousSocketChannel] = new CopyOnWriteArrayList()
		@volatile private var closed: Boolean = false

		private val serverChannel: AsynchronousServerSocketChannel =
			AsynchronousServerSocketChannel.open(group).bind(new InetSocketAddress("127.0.0.1", 0))

		val address: SocketAddress = serverChannel.getLocalAddress

		acceptNext()

		private def acceptNext(): Unit = {
			if !closed && serverChannel.isOpen then {
				serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(socketChannel: AsynchronousSocketChannel, attachment: Null): Unit = {
						if !closed then {
							acceptNext()
							openChannels.add(socketChannel)
							serveHandshake(socketChannel)
						} else {
							try socketChannel.close() catch { case NonFatal(_) => () }
						}
					}

					override def failed(exc: Throwable, attachment: Null): Unit = {
						if !closed && serverChannel.isOpen then acceptNext()
					}
				})
			}
		}

		private def serveHandshake(socketChannel: AsynchronousSocketChannel): Unit = {
			val localAddr = try socketChannel.getLocalAddress catch { case _: Throwable => address }
			val remoteAddr = try Maybe(socketChannel.getRemoteAddress) catch { case _: Throwable => Maybe.empty }
			val context = new ChannelTransportContext(localAddr, remoteAddr, new ChannelId(ChannelOrigin.ACCEPTED, remoteAddr))
			val transmitter = new PipelinedTransmitter[ClusterWireMessage](socketChannel, context)
			val receiver = new Receiver(socketChannel, context, blockingIoExecutor = BlockingIoExecutor.Default)

			receiver.receive[HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 0L, TimeUnit.MILLISECONDS) {
				case ClientHandshake(_) =>
					val ack = HandshakeAck(participantId, ProtocolVersion.OF_THIS_PROJECT, 65536)
					transmitter.transmit(ack, ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)
					serveAdminRequests(socketChannel, receiver, transmitter)
				case _ =>
					try socketChannel.close() catch { case NonFatal(_) => () }
			}(using handshakeRequestDeserializer)
		}

		private def serveAdminRequests(
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage]
		): Unit = {
			if !closed && socketChannel.isOpen then {
				receiver.receive[ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 0L, TimeUnit.MILLISECONDS) {
					case SubmitElectorateChange(corrId, requestId, desiredSet) =>
						receivedRequests.add((requestId, desiredSet))
						val maybeReply = handler(requestId, desiredSet, socketChannel)
						if maybeReply.isDefined then {
							transmitter.transmit(SubmitElectorateChangeReply(corrId, maybeReply.get), ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)
							serveAdminRequests(socketChannel, receiver, transmitter)
						}
					case _ =>
						try socketChannel.close() catch { case NonFatal(_) => () }
				}(using clientRpcRequestDeserializer)
			}
		}

		def close(): Unit = {
			closed = true
			try serverChannel.close() catch { case NonFatal(_) => () }
			val iterator = openChannels.iterator()
			while iterator.hasNext do {
				try iterator.next().close() catch { case NonFatal(_) => () }
			}
			openChannels.clear()
		}
	}

	private def withChannelGroup[A](body: AsynchronousChannelGroup => A): A = {
		val threadCounter = new AtomicInteger(0)
		val factory: ThreadFactory = (runnable: Runnable) => {
			val t = new Thread(runnable, s"admin-client-test-io-${threadCounter.incrementAndGet()}")
			t.setDaemon(true)
			t
		}
		val group = AsynchronousChannelGroup.withFixedThreadPool(2, factory)
		try body(group)
		finally {
			group.shutdownNow()
			group.awaitTermination(2, TimeUnit.SECONDS)
		}
	}

	/** Allocates an ephemeral loopback port and immediately closes it so outbound connects receive deterministic connection refusal. */
	private def closedLoopbackAddress(): SocketAddress = {
		val probe = AsynchronousServerSocketChannel.open().bind(new InetSocketAddress("127.0.0.1", 0))
		val addr = probe.getLocalAddress
		probe.close()
		addr
	}

	testWithSchedulingProvider("ClusterAdminClient follows AskTheLeader and caches sticky leader hint, clearing it when excluded") { provider =>
		withChannelGroup { serverGroup =>
			val follower = new ScriptedAdminParticipantServer("node-follower", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.AskTheLeader(ListSet("node-leader", "node-follower")))
			})
			val leader = new ScriptedAdminParticipantServer("node-leader", serverGroup, { (reqId, _, _) =>
				if reqId == "req-1" then Maybe.some(ElectorateChangeResponse.SuccessfullyChanged(3L))
				else Maybe.some(ElectorateChangeResponse.SuccessfullyChanged(5L))
			})
			val addresses = Map("node-follower" -> follower.address, "node-leader" -> leader.address).withDefaultValue(closedLoopbackAddress())
			val sequencer = provider.provide("admin-client-redirect")
			val clientSdm = new TestAdminClientSdm(sequencer, addresses)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-follower"))

			try {
				val firstPromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-1", Set("node-leader", "node-new")).andThen(firstPromise.success, firstPromise.failure)
				}
				assertEquals(Await.result(firstPromise.future, 5.seconds), ElectorateChangeOutcome.Changed(3L))
				assertEquals(readLeaderHint(clientSdm.sequencer)(client.currentLeaderHint), Maybe.some("node-leader"))
				assertEquals(follower.receivedRequests.size(), 1)
				assertEquals(leader.receivedRequests.size(), 1)

				// Second request excludes node-leader -> sticky hint hits node-leader directly, then clears upon commit.
				val secondPromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-2", Set("node-new", "node-other")).andThen(secondPromise.success, secondPromise.failure)
				}
				assertEquals(Await.result(secondPromise.future, 5.seconds), ElectorateChangeOutcome.Changed(5L))
				assertEquals(readLeaderHint(clientSdm.sequencer)(client.currentLeaderHint), Maybe.empty)
				assertEquals(follower.receivedRequests.size(), 1)
				assertEquals(leader.receivedRequests.size(), 2)
			} finally {
				client.close()
				follower.close()
				leader.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient reconciles tracking-lost, disconnect, ghost leader, and same-target AnotherChangeInProgress") { provider =>
		withChannelGroup { serverGroup =>
			val deadAddr = closedLoopbackAddress()
			val trackingLostNode = new ScriptedAdminParticipantServer("node-1", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.RequestTrackingLostAfterFirstPhaseStarted(ListSet("node-dead", "node-ghost")))
			})
			val ghostNode = new ScriptedAdminParticipantServer("node-ghost", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.WaitGhostLeaderIsDemoted(ListSet("node-new-leader")))
			})
			val newLeaderAttempts = new AtomicInteger(0)
			val newLeader = new ScriptedAdminParticipantServer("node-new-leader", serverGroup, { (reqId, desired, _) =>
				val attempt = newLeaderAttempts.incrementAndGet()
				if attempt == 1 then {
					Maybe.some(ElectorateChangeResponse.AnotherChangeInProgress(reqId, desired, ListSet("node-new-leader")))
				} else if reqId == "req-conflict" then {
					Maybe.some(ElectorateChangeResponse.AnotherChangeInProgress("req-active", Set("node-1", "node-new-leader"), ListSet("node-new-leader")))
				} else {
					Maybe.some(ElectorateChangeResponse.AlreadyChanged(7L))
				}
			})

			val addresses = Map(
				"node-1" -> trackingLostNode.address,
				"node-dead" -> deadAddr,
				"node-ghost" -> ghostNode.address,
				"node-new-leader" -> newLeader.address
			).withDefaultValue(deadAddr)
			val sequencer = provider.provide("admin-client-reconcile")
			val config = Nio2ClusterAdminClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 500L),
				requestTimeout = 8000L,
				initialRetryDelay = 15L,
				maxRetryDelay = 50L
			)
			val clientSdm = new TestAdminClientSdm(sequencer, addresses, config)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-1"))

			try {
				val reconcilePromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-reconcile", Set("node-new-leader", "node-observer")).andThen(reconcilePromise.success, reconcilePromise.failure)
				}
				assertEquals(Await.result(reconcilePromise.future, 5.seconds), ElectorateChangeOutcome.AlreadyChanged(7L))
				assertEquals(readLeaderHint(clientSdm.sequencer)(client.currentLeaderHint), Maybe.some("node-new-leader"))

				val conflictPromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-conflict", Set("node-1", "node-observer")).andThen(conflictPromise.success, conflictPromise.failure)
				}
				assertEquals(
					Await.result(conflictPromise.future, 5.seconds),
					ElectorateChangeOutcome.ConflictingChangeInProgress("req-active", Set("node-1", "node-new-leader"))
				)
			} finally {
				client.close()
				trackingLostNode.close()
				ghostNode.close()
				newLeader.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient enforces requestTimeout across backoff retries when cluster cannot converge") { provider =>
		withChannelGroup { serverGroup =>
			val attemptCounter = new AtomicInteger(0)
			val secluded = new ScriptedAdminParticipantServer("node-secluded", serverGroup, { (_, _, _) =>
				attemptCounter.incrementAndGet()
				Maybe.some(ElectorateChangeResponse.Secluded(ListSet.empty))
			})
			val sequencer = provider.provide("admin-client-timeout")
			val config = Nio2ClusterAdminClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 500L, watchdogTickInterval = 20L),
				requestTimeout = 400L,
				initialRetryDelay = 15L,
				maxRetryDelay = 40L
			)
			val clientSdm = new TestAdminClientSdm(sequencer, _ => secluded.address, config)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-secluded"))

			try {
				val failurePromise = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-timeout", Set("node-secluded")).andThen(
						res => failurePromise.failure(new AssertionError(s"Expected TimeoutException, got $res")),
						err => failurePromise.success(err)
					)
				}
				val failure = Await.result(failurePromise.future, 5.seconds)
				assert(failure.isInstanceOf[TimeoutException], s"Expected TimeoutException, got $failure")
				assert(attemptCounter.get() >= 2, s"Expected multiple retry rounds before deadline, got ${attemptCounter.get()}")
			} finally {
				client.close()
				secluded.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient executes contactAddressOf off sequencer") { provider =>
		withChannelGroup { serverGroup =>
			val server = new ScriptedAdminParticipantServer("node-single", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.SuccessfullyChanged(1L))
			})
			val sequencer = provider.provide("admin-client-isolation")
			val calledOnSequencer = new AtomicBoolean(false)
			val addressResolvedLatch = new CountDownLatch(1)
			val clientSdm = new TestAdminClientSdm(
				sequencer,
				_ => {
					if sequencer.isInSequence then calledOnSequencer.set(true)
					addressResolvedLatch.countDown()
					server.address
				}
			)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-single"))

			try {
				val resultPromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-iso", Set("node-single")).andThen(resultPromise.success, resultPromise.failure)
				}
				assertEquals(Await.result(resultPromise.future, 5.seconds), ElectorateChangeOutcome.Changed(1L))
				assert(addressResolvedLatch.await(2, TimeUnit.SECONDS))
				assert(!calledOnSequencer.get(), "contactAddressOf must never execute inline on sequencer")
			} finally {
				client.close()
				server.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient.close fails active and subsequent requests with ClosedChannelException") { provider =>
		withChannelGroup { serverGroup =>
			val requestArrivedLatch = new CountDownLatch(1)
			val silentServer = new ScriptedAdminParticipantServer("node-silent", serverGroup, { (_, _, _) =>
				requestArrivedLatch.countDown()
				// Drop reply intentionally so the request stays in flight until client.close().
				Maybe.empty
			})
			val sequencer = provider.provide("admin-client-close")
			val clientSdm = new TestAdminClientSdm(sequencer, _ => silentServer.address)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-silent"))

			try {
				val inFlightFailure = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-inflight", Set("node-silent")).andThen(
						res => inFlightFailure.failure(new AssertionError(s"Expected ClosedChannelException, got $res")),
						err => inFlightFailure.success(err)
					)
				}
				assert(requestArrivedLatch.await(3, TimeUnit.SECONDS), "Expected request to reach server before close()")
				client.close()

				val err = Await.result(inFlightFailure.future, 3.seconds)
				assert(err.isInstanceOf[ClosedChannelException], s"Expected ClosedChannelException, got $err")

				val postCloseFailure = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-after-close", Set("node-silent")).andThen(
						res => postCloseFailure.failure(new AssertionError(s"Expected ClosedChannelException, got $res")),
						e => postCloseFailure.success(e)
					)
				}
				val postErr = Await.result(postCloseFailure.future, 3.seconds)
				assert(postErr.isInstanceOf[ClosedChannelException], s"Expected ClosedChannelException after close, got $postErr")
			} finally {
				client.close()
				silentServer.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient settles promptly with AllKnownParticipantsStopped when all loopback peers reply Stopped") { provider =>
		withChannelGroup { serverGroup =>
			val server1 = new ScriptedAdminParticipantServer("node-1", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.Stopped(ListSet.empty))
			})
			val server2 = new ScriptedAdminParticipantServer("node-2", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.Stopped(ListSet.empty))
			})
			val addresses = Map("node-1" -> server1.address, "node-2" -> server2.address).withDefaultValue(closedLoopbackAddress())
			val sequencer = provider.provide("admin-client-all-stopped")
			val config = Nio2ClusterAdminClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 500L),
				requestTimeout = 8000L
			)
			val clientSdm = new TestAdminClientSdm(sequencer, addresses, config)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-1", "node-2"))

			try {
				val outcomePromise = Promise[ElectorateChangeOutcome[String]]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-stopped", Set.empty).andThen(outcomePromise.success, outcomePromise.failure)
				}
				val outcome = Await.result(outcomePromise.future, 3.seconds)
				assertEquals(outcome, ElectorateChangeOutcome.AllKnownParticipantsStopped(ListSet("node-1", "node-2")))
				assertEquals(server1.receivedRequests.size(), 1)
				assertEquals(server2.receivedRequests.size(), 1)
			} finally {
				client.close()
				server1.close()
				server2.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterAdminClient does not emit AllKnownParticipantsStopped when Stopped is mixed with connection refusal") { provider =>
		withChannelGroup { serverGroup =>
			val stoppedServer = new ScriptedAdminParticipantServer("node-1", serverGroup, { (_, _, _) =>
				Maybe.some(ElectorateChangeResponse.Stopped(ListSet.empty))
			})
			val deadAddress = closedLoopbackAddress()
			val addresses = Map("node-1" -> stoppedServer.address, "node-2" -> deadAddress).withDefaultValue(deadAddress)
			val sequencer = provider.provide("admin-client-mixed-stopped-error")
			val config = Nio2ClusterAdminClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 80L, watchdogTickInterval = 20L),
				requestTimeout = 500L,
				initialRetryDelay = 15L,
				maxRetryDelay = 40L
			)
			val clientSdm = new TestAdminClientSdm(sequencer, addresses, config)
			val client = new clientSdm.ClusterAdminClient(ListSet("node-1", "node-2"))

			try {
				val failurePromise = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.requestElectorateChange("req-mixed", Set.empty).andThen(
						res => failurePromise.failure(new AssertionError(s"Expected TimeoutException, got $res")),
						err => failurePromise.success(err)
					)
				}
				val failure = Await.result(failurePromise.future, 5.seconds)
				assert(failure.isInstanceOf[TimeoutException], s"Expected TimeoutException, got $failure")
				assert(stoppedServer.receivedRequests.size() >= 2, s"Expected retries across rounds, got ${stoppedServer.receivedRequests.size()}")
			} finally {
				client.close()
				stoppedServer.close()
			}
		}
	}
}
