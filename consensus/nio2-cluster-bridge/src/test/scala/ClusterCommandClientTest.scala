package readren.consensus
package nio2

import munit.FunSuite
import readren.common.{BlockingIoExecutor, BufferByteSource, ByteSink, ByteSource, FileByteSink, FileByteSource, Maybe}
import readren.consensus.protocol.*
import readren.nexus.cluster.channel.{PipelinedTransmitter, Receiver}
import readren.nexus.cluster.serialization.*
import readren.nexus.cluster.serialization.CommonSerializers.given
import readren.nexus.cluster.service.{ChannelId, ChannelOrigin}
import readren.sequencer.{Doer, MilliDuration, SchedulingDoer, SchedulingExtension}

import java.net.{InetSocketAddress, SocketAddress}
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousChannelGroup, AsynchronousServerSocketChannel, AsynchronousSocketChannel, ClosedChannelException, CompletionHandler}
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, RejectedExecutionException, ThreadFactory, TimeUnit, TimeoutException}
import scala.collection.immutable.ListSet
import scala.concurrent.duration.*
import scala.concurrent.{Await, Promise}
import scala.util.control.NonFatal

class ClusterCommandClientTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	override val munitTimeout: Duration = 30.seconds

	private def readLeaderHint(sequencer: SchedulingDoer)(read: => Maybe[String]): Maybe[String] = {
		val promise = Promise[Maybe[String]]()
		sequencer.run {
			promise.trySuccess(read)
		}
		Await.result(promise.future, 5.seconds)
	}

	/** Shared domain wire types mixed into both [[ServerWireProtocolCdm]] and [[TestClientSdm]]. */
	private trait TestClientWireTypes extends ConsensusWireTypesCdm {
		override type ParticipantId = String
		override type ClientId = String
		override type ClientCommand = String
		override type StateMachineResponse = String
		override def discardClientCommand(command: String): Unit = ()
	}

	/** Standalone server-side wire protocol instance proving [[Nio2ClusterCommandClientSdm]] interoperates over the 3-codec [[CommandClientWireProtocol]] with a 5-codec [[BridgeWireProtocol]] server (without [[Nio2ClusterBridgeCdm]] or [[Deserializer]] of `StateMachineResponse`). */
	private object ServerWireProtocolCdm extends BridgeWireProtocolCdm, TestClientWireTypes
	import ServerWireProtocolCdm.wireProtocol.{clusterWireMessageSerializer, *}

	/** Test [[Nio2ClusterCommandClientSdm]] mixing [[TestClientWireTypes]] to verify SDM path-dependent type unification. */
	private final class TestClientSdm(
		override val sequencer: SchedulingDoer,
		addressLookup: String => SocketAddress,
		override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config.Default
	) extends Nio2ClusterCommandClientSdm, TestClientWireTypes {
		override def contactAddressOf(id: String): SocketAddress = addressLookup(id)
	}

	/** Scriptable NIO.2 fake participant speaking [[BridgeWireProtocol]] over loopback TCP. */
	private final class ScriptedParticipantServer(
		val participantId: String,
		group: AsynchronousChannelGroup,
		handler: (String, CommandAttemptFlag, AsynchronousSocketChannel) => Maybe[ServerWireProtocolCdm.ResponseToClient]
	) {
		val receivedRequests: CopyOnWriteArrayList[(String, CommandAttemptFlag)] = new CopyOnWriteArrayList()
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
					serveCommands(socketChannel, receiver, transmitter)
				case _ =>
					try socketChannel.close() catch { case NonFatal(_) => () }
			}(using handshakeRequestDeserializer)
		}

		private def serveCommands(
			socketChannel: AsynchronousSocketChannel,
			receiver: Receiver,
			transmitter: PipelinedTransmitter[ClusterWireMessage]
		): Unit = {
			if !closed && socketChannel.isOpen then {
				receiver.receive[ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 0L, TimeUnit.MILLISECONDS) {
					case SubmitClientCommand(corrId, command, attemptFlag) =>
						receivedRequests.add((command, attemptFlag))
						val maybeReply = handler(command, attemptFlag, socketChannel)
						if maybeReply.isDefined then {
							transmitter.transmit(SubmitClientCommandReply(corrId, maybeReply.get), ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)
							serveCommands(socketChannel, receiver, transmitter)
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
			val t = new Thread(runnable, s"cmd-client-test-io-${threadCounter.incrementAndGet()}")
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

	testWithSchedulingProvider("ClusterCommandClient follows RedirectTo and caches sticky leader hint across commands") { provider =>
		withChannelGroup { serverGroup =>
			val follower = new ScriptedParticipantServer("node-follower", serverGroup, { (_, _, _) =>
				Maybe.some(ServerWireProtocolCdm.RedirectTo(ListSet("node-leader", "node-follower")))
			})
			val leader = new ScriptedParticipantServer("node-leader", serverGroup, { (cmd, _, _) =>
				Maybe.some(ServerWireProtocolCdm.Processed(1L, s"applied-$cmd"))
			})
			val addresses = Map("node-follower" -> follower.address, "node-leader" -> leader.address)
			val sequencer = provider.provide("cmd-client-redirect")
			val clientSdm = new TestClientSdm(sequencer, id => addresses(id))
			val client = new clientSdm.ClusterCommandClient(ListSet("node-follower"))

			try {
				val firstPromise = Promise[clientSdm.Processed]()
				clientSdm.sequencer.run {
					val submission: clientSdm.sequencer.Capture[clientSdm.Processed] = client.submit("cmd-1")
					submission.andThen(firstPromise.success, firstPromise.failure)
				}
				val firstResult = Await.result(firstPromise.future, 5.seconds)
				assertEquals(firstResult, clientSdm.Processed(1L, "applied-cmd-1"))
				assertEquals(readLeaderHint(clientSdm.sequencer)(client.currentLeaderHint), Maybe.some("node-leader"))
				assertEquals(follower.receivedRequests.size(), 1)
				assertEquals(follower.receivedRequests.get(0), ("cmd-1", FIRST_ATTEMPT))
				assertEquals(leader.receivedRequests.size(), 1)
				assertEquals(leader.receivedRequests.get(0), ("cmd-1", REDIRECTED))

				val secondPromise = Promise[clientSdm.Processed]()
				clientSdm.sequencer.run {
					client.submit("cmd-2").andThen(secondPromise.success, secondPromise.failure)
				}
				val secondResult = Await.result(secondPromise.future, 5.seconds)
				assertEquals(secondResult, clientSdm.Processed(1L, "applied-cmd-2"))
				// Subsequent submission goes directly to sticky leader on FIRST_ATTEMPT without hitting follower.
				assertEquals(follower.receivedRequests.size(), 1)
				assertEquals(leader.receivedRequests.size(), 2)
				assertEquals(leader.receivedRequests.get(1), ("cmd-2", FIRST_ATTEMPT))
			} finally {
				client.close()
				follower.close()
				leader.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterCommandClient promotes CommandAttemptFlag across RedirectTo, dead-node failure, Unable hints, and final commit") { provider =>
		withChannelGroup { serverGroup =>
			val deadAddress = closedLoopbackAddress()
			val follower = new ScriptedParticipantServer("node-follower", serverGroup, { (_, _, _) =>
				// Advises an unreachable former leader alongside itself; cycle suppression must prevent retrying node-follower in the same round.
				Maybe.some(ServerWireProtocolCdm.RedirectTo(ListSet("node-dead", "node-follower")))
			})
			val isolated = new ScriptedParticipantServer("node-isolated", serverGroup, { (_, _, _) =>
				Maybe.some(ServerWireProtocolCdm.Unable(LEADERSHIP_VACATED | FALLBACK, ListSet("node-new-leader")))
			})
			val newLeader = new ScriptedParticipantServer("node-new-leader", serverGroup, { (cmd, _, _) =>
				Maybe.some(ServerWireProtocolCdm.Processed(7L, s"committed-$cmd"))
			})
			val addresses = Map(
				"node-follower" -> follower.address,
				"node-dead" -> deadAddress,
				"node-isolated" -> isolated.address,
				"node-new-leader" -> newLeader.address
			)
			val sequencer = provider.provide("cmd-client-failover")
			val config = Nio2ClusterCommandClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 500L, watchdogTickInterval = 20L),
				commandTimeout = 5000L,
				initialRetryDelay = 15L,
				maxRetryDelay = 50L
			)
			val clientSdm = new TestClientSdm(sequencer, id => addresses(id), config)
			val client = new clientSdm.ClusterCommandClient(ListSet("node-follower", "node-isolated"))

			try {
				val resultPromise = Promise[clientSdm.Processed]()
				clientSdm.sequencer.run {
					client.submit("cmd-failover").andThen(resultPromise.success, resultPromise.failure)
				}
				val result = Await.result(resultPromise.future, 5.seconds)
				assertEquals(result, clientSdm.Processed(7L, "committed-cmd-failover"))
				assertEquals(follower.receivedRequests.size(), 1)
				assertEquals(follower.receivedRequests.get(0)._2, FIRST_ATTEMPT)
				assertEquals(isolated.receivedRequests.size(), 1)
				assertEquals(isolated.receivedRequests.get(0)._2, LEADERSHIP_VACATED)
				assertEquals(newLeader.receivedRequests.size(), 1)
				assertEquals(newLeader.receivedRequests.get(0)._2, LEADERSHIP_VACATED | FALLBACK)
				assertEquals(readLeaderHint(clientSdm.sequencer)(client.currentLeaderHint), Maybe.some("node-new-leader"))
			} finally {
				client.close()
				follower.close()
				isolated.close()
				newLeader.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterCommandClient enforces commandTimeout across backoff retries when cluster cannot commit") { provider =>
		withChannelGroup { serverGroup =>
			val attemptCounter = new AtomicInteger(0)
			val unavailable = new ScriptedParticipantServer("node-unavailable", serverGroup, { (_, _, _) =>
				attemptCounter.incrementAndGet()
				Maybe.some(ServerWireProtocolCdm.Unable(FALLBACK, ListSet.empty))
			})
			val sequencer = provider.provide("cmd-client-timeout")
			val config = Nio2ClusterCommandClientSdm.Config(
				transportConfig = ClusterBridgeConfig(connectTimeout = 500L, watchdogTickInterval = 20L),
				commandTimeout = 400L,
				initialRetryDelay = 15L,
				maxRetryDelay = 40L
			)
			val clientSdm = new TestClientSdm(sequencer, _ => unavailable.address, config)
			val client = new clientSdm.ClusterCommandClient(ListSet("node-unavailable"))

			try {
				val failurePromise = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.submit("cmd-timeout").andThen(
						res => failurePromise.failure(new AssertionError(s"Expected TimeoutException, got $res")),
						err => failurePromise.success(err)
					)
				}
				val failure = Await.result(failurePromise.future, 5.seconds)
				assert(failure.isInstanceOf[TimeoutException], s"Expected TimeoutException, got $failure")
				assert(attemptCounter.get() >= 2, s"Expected multiple retry rounds before deadline, got ${attemptCounter.get()}")
			} finally {
				client.close()
				unavailable.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterCommandClient executes contactAddressOf off sequencer") { provider =>
		withChannelGroup { serverGroup =>
			val server = new ScriptedParticipantServer("node-single", serverGroup, { (cmd, _, _) =>
				Maybe.some(ServerWireProtocolCdm.Processed(1L, cmd))
			})
			val sequencer = provider.provide("cmd-client-isolation")
			val calledOnSequencer = new AtomicBoolean(false)
			val addressResolvedLatch = new CountDownLatch(1)
			val clientSdm = new TestClientSdm(
				sequencer,
				_ => {
					if sequencer.isInSequence then calledOnSequencer.set(true)
					addressResolvedLatch.countDown()
					server.address
				}
			)
			val client = new clientSdm.ClusterCommandClient(ListSet("node-single"))

			try {
				val resultPromise = Promise[clientSdm.Processed]()
				clientSdm.sequencer.run {
					client.submit("cmd-iso").andThen(resultPromise.success, resultPromise.failure)
				}
				assertEquals(Await.result(resultPromise.future, 5.seconds), clientSdm.Processed(1L, "cmd-iso"))
				assert(addressResolvedLatch.await(2, TimeUnit.SECONDS))
				assert(!calledOnSequencer.get(), "contactAddressOf must never execute inline on sequencer")
			} finally {
				client.close()
				server.close()
			}
		}
	}

	testWithSchedulingProvider("ClusterCommandClient.close fails active and subsequent commands with ClosedChannelException") { provider =>
		withChannelGroup { serverGroup =>
			val requestArrivedLatch = new CountDownLatch(1)
			val silentServer = new ScriptedParticipantServer("node-silent", serverGroup, { (_, _, _) =>
				requestArrivedLatch.countDown()
				// Drop reply intentionally so the command stays in flight until client.close().
				Maybe.empty
			})
			val sequencer = provider.provide("cmd-client-close")
			val clientSdm = new TestClientSdm(sequencer, _ => silentServer.address)
			val client = new clientSdm.ClusterCommandClient(ListSet("node-silent"))

			try {
				val inFlightFailure = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.submit("cmd-inflight").andThen(
						res => inFlightFailure.failure(new AssertionError(s"Expected ClosedChannelException, got $res")),
						err => inFlightFailure.success(err)
					)
				}
				assert(requestArrivedLatch.await(3, TimeUnit.SECONDS), "Expected command to reach server before close()")
				client.close()

				val err = Await.result(inFlightFailure.future, 3.seconds)
				assert(err.isInstanceOf[ClosedChannelException], s"Expected ClosedChannelException, got $err")

				val postCloseFailure = Promise[Throwable]()
				clientSdm.sequencer.run {
					client.submit("cmd-after-close").andThen(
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

	private final case class ClientOnlyId(label: String)
	private object ClientOnlyId {
		given Ordering[ClientOnlyId] = Ordering.by(_.label)
	}
	private final case class WriteOnlyCommand(body: String)
	private final case class ReadOnlyResponse(tag: String)

	private trait AsymmetricWireTypes extends ConsensusWireTypesCdm {
		override type ParticipantId = ClientOnlyId
		override type ClientId = String
		override type ClientCommand = WriteOnlyCommand
		override type StateMachineResponse = ReadOnlyResponse
		override def discardClientCommand(command: WriteOnlyCommand): Unit = ()
	}

	test("Nio2ClusterCommandClientSdm compiles and executes with strictly 3 directional client codecs against a 5-codec BridgeWireProtocolCdm server") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				val strSer: Serializer[String] = summon
				val strDeser: Deserializer[String] = summon

				object ServerProtocolCdm extends BridgeWireProtocolCdm, AsymmetricWireTypes {
					override given participantIdSerializer: Serializer[ClientOnlyId] =
						(id: ClientOnlyId, writer: Serializer.Writer) => strSer.serialize(id.label, writer)
					override given participantIdDeserializer: Deserializer[ClientOnlyId] =
						(reader: Deserializer.Reader) => ClientOnlyId(strDeser.deserialize(reader))
					override given clientCommandSerializer: Serializer[WriteOnlyCommand] =
						(cmd: WriteOnlyCommand, writer: Serializer.Writer) => strSer.serialize(cmd.body, writer)
					override given clientCommandDeserializer: Deserializer[WriteOnlyCommand] =
						(reader: Deserializer.Reader) => WriteOnlyCommand(strDeser.deserialize(reader))
					override given stateMachineResponseSerializer: Serializer[ReadOnlyResponse] =
						(resp: ReadOnlyResponse, writer: Serializer.Writer) => strSer.serialize(resp.tag, writer)
				}

				val serverChannel = AsynchronousServerSocketChannel.open(serverGroup).bind(new InetSocketAddress("127.0.0.1", 0))
				val serverAddr = serverChannel.getLocalAddress
				val serverConnPromise = Promise[AsynchronousSocketChannel]()
				serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(ch: AsynchronousSocketChannel, att: Null): Unit = serverConnPromise.trySuccess(ch)
					override def failed(exc: Throwable, att: Null): Unit = serverConnPromise.tryFailure(exc)
				})

				// Only the 3 client codecs exist in this lexical scope; none of Serializer[ClientOnlyId], Deserializer[WriteOnlyCommand], or Serializer[ReadOnlyResponse] are provided.
				object ClientSdm extends Nio2ClusterCommandClientSdm, AsymmetricWireTypes {
					override val sequencer: SchedulingDoer = provider.provide("cmd-client-asymmetric-3-codecs")
					override given clientCommandSerializer: Serializer[WriteOnlyCommand] =
						(cmd: WriteOnlyCommand, writer: Serializer.Writer) => strSer.serialize(cmd.body, writer)
					override given participantIdDeserializer: Deserializer[ClientOnlyId] =
						(reader: Deserializer.Reader) => ClientOnlyId(strDeser.deserialize(reader))
					override given stateMachineResponseDeserializer: Deserializer[ReadOnlyResponse] =
						(reader: Deserializer.Reader) => ReadOnlyResponse(strDeser.deserialize(reader))
					override def contactAddressOf(id: ClientOnlyId): SocketAddress = serverAddr
				}

				val client = new ClientSdm.ClusterCommandClient(ListSet(ClientOnlyId("node-1")))
				var srvSock: AsynchronousSocketChannel | Null = null
				try {
					val resultPromise = Promise[ClientSdm.Processed]()
					ClientSdm.sequencer.run {
						client.submit(WriteOnlyCommand("hello-3-codecs")).andThen(resultPromise.success, resultPromise.failure)
					}

					srvSock = Await.result(serverConnPromise.future, 5.seconds)
					val rxCtx = new ChannelTransportContext(serverAddr, Maybe.empty, new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty))
					val tx = new PipelinedTransmitter[ServerProtocolCdm.wireProtocol.ClusterWireMessage](srvSock, rxCtx)
					val rx = new Receiver(srvSock, rxCtx, blockingIoExecutor = BlockingIoExecutor.Default)

					rx.receive[ServerProtocolCdm.wireProtocol.HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
						case ServerProtocolCdm.wireProtocol.ClientHandshake(_) =>
							tx.transmit(
								ServerProtocolCdm.wireProtocol.HandshakeAck(ClientOnlyId("node-1"), ProtocolVersion.OF_THIS_PROJECT, 65536),
								ProtocolVersion.OF_THIS_PROJECT
							) { _ => () }(using ServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
							rx.receive[ServerProtocolCdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
								case ServerProtocolCdm.wireProtocol.SubmitClientCommand(corrId, cmd, _) =>
									tx.transmit(
										ServerProtocolCdm.wireProtocol.SubmitClientCommandReply(corrId, ServerProtocolCdm.Processed(99L, ReadOnlyResponse(s"ok-${cmd.body}"))),
										ProtocolVersion.OF_THIS_PROJECT
									) { _ => () }(using ServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
								case _ => ()
							}(using ServerProtocolCdm.wireProtocol.clientRpcRequestDeserializer)
						case _ => ()
					}(using ServerProtocolCdm.wireProtocol.handshakeRequestDeserializer)

					val result = Await.result(resultPromise.future, 5.seconds)
					assertEquals(result, ClientSdm.Processed(99L, ReadOnlyResponse("ok-hello-3-codecs")))
				} finally {
					client.close()
					if srvSock ne null then try srvSock.close() catch { case NonFatal(_) => () }
					try serverChannel.close() catch { case NonFatal(_) => () }
				}
			}
		}
	}

	/** Delegating [[SchedulingDoer]] test wrapper allowing tests to intercept `executeSequentially` and simulate concurrent shutdown rejections. */
	private final class InterceptingSchedulingDoer(
		val delegate: SchedulingDoer,
		shouldRejectExecuteSequentially: () => Boolean
	) extends Doer, SchedulingExtension {
		override type Tag = delegate.Tag
		override val tag: Tag = delegate.tag
		override type Schedule = delegate.Schedule
		override type Delay = delegate.Delay

		override def executeSequentially(runnable: Runnable): Unit = {
			if shouldRejectExecuteSequentially() then throw new RejectedExecutionException("simulated shutdown race")
			else delegate.executeSequentially(runnable)
		}
		override def currentExecutionSerial: Doer.ExecutionSerial = delegate.currentExecutionSerial
		override def currentlyRunningDoer: Maybe[Doer] =
			if delegate.currentlyRunningDoer.value eq delegate then Maybe.some(this)
			else delegate.currentlyRunningDoer

		override def newDelaySchedule(delay: MilliDuration): Delay = delegate.newDelaySchedule(delay)
		override def newFixedRateSchedule(initialDelay: MilliDuration, interval: MilliDuration): Schedule =
			delegate.newFixedRateSchedule(initialDelay, interval)
		override def newFixedDelaySchedule(initialDelay: MilliDuration, delay: MilliDuration): Schedule =
			delegate.newFixedDelaySchedule(initialDelay, delay)
		override def scheduleSequentially(schedule: Schedule, routine: Schedule => Unit): Unit =
			delegate.scheduleSequentially(schedule, routine)
		override def cancel(schedule: Schedule): Unit = delegate.cancel(schedule)
		override def cancelAll(): Unit = delegate.cancelAll()
		override def wasActivated(schedule: Schedule): Boolean = delegate.wasActivated(schedule)
		override def isCanceled(schedule: Schedule): Boolean = delegate.isCanceled(schedule)
	}

	test("ClusterCommandClient retains out-of-line staged ByteSource in Processed StateMachineResponse until caller reads and closes it") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				trait StreamingWireTypes extends ConsensusWireTypesCdm {
					override type ParticipantId = String
					override type ClientId = String
					override type ClientCommand = String
					override type StateMachineResponse = ByteSource
					override def discardClientCommand(command: String): Unit = ()
				}
				object StreamingServerProtocolCdm extends BridgeWireProtocolCdm, StreamingWireTypes

				val expectedBytes = Array.tabulate[Byte](512)(idx => (idx % 251).toByte)
				val serverChannel = AsynchronousServerSocketChannel.open(serverGroup).bind(new InetSocketAddress("127.0.0.1", 0))
				val serverAddr = serverChannel.getLocalAddress
				val serverConnPromise = Promise[AsynchronousSocketChannel]()
				serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(ch: AsynchronousSocketChannel, att: Null): Unit = serverConnPromise.trySuccess(ch)
					override def failed(exc: Throwable, att: Null): Unit = serverConnPromise.tryFailure(exc)
				})

				object ClientSdm extends Nio2ClusterCommandClientSdm, StreamingWireTypes {
					override val sequencer: SchedulingDoer = provider.provide("cmd-client-staged-resp")
					override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
						transportConfig = ClusterBridgeConfig(inboundStagingAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 64)),
						commandTimeout = 5000L
					)
					override def contactAddressOf(id: String): SocketAddress = serverAddr
				}

				val client = new ClientSdm.ClusterCommandClient(ListSet("node-1"))
				var srvSock: AsynchronousSocketChannel | Null = null
				var receivedResponse: Maybe[ByteSource] = Maybe.empty
				try {
					val resultPromise = Promise[ClientSdm.Processed]()
					ClientSdm.sequencer.run {
						client.submit("cmd-stream-resp").andThen(resultPromise.success, resultPromise.failure)
					}

					srvSock = Await.result(serverConnPromise.future, 5.seconds)
					val rxCtx = new ChannelTransportContext(serverAddr, Maybe.empty, new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty))
					val tx = new PipelinedTransmitter[StreamingServerProtocolCdm.wireProtocol.ClusterWireMessage](srvSock, rxCtx)
					val rx = new Receiver(srvSock, rxCtx, blockingIoExecutor = BlockingIoExecutor.Default)

					rx.receive[StreamingServerProtocolCdm.wireProtocol.HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
						case StreamingServerProtocolCdm.wireProtocol.ClientHandshake(_) =>
							tx.transmit(
								StreamingServerProtocolCdm.wireProtocol.HandshakeAck("node-1", ProtocolVersion.OF_THIS_PROJECT, 65536),
								ProtocolVersion.OF_THIS_PROJECT
							) { _ => () }(using StreamingServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
							rx.receive[StreamingServerProtocolCdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
								case StreamingServerProtocolCdm.wireProtocol.SubmitClientCommand(corrId, _, _) =>
									val payload = new BufferByteSource(ByteBuffer.wrap(expectedBytes))
									tx.transmit(
										StreamingServerProtocolCdm.wireProtocol.SubmitClientCommandReply(corrId, StreamingServerProtocolCdm.Processed(1L, payload)),
										ProtocolVersion.OF_THIS_PROJECT
									) { _ => () }(using StreamingServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
								case _ => ()
							}(using StreamingServerProtocolCdm.wireProtocol.clientRpcRequestDeserializer)
						case _ => ()
					}(using StreamingServerProtocolCdm.wireProtocol.handshakeRequestDeserializer)

					val processed = Await.result(resultPromise.future, 5.seconds)
					receivedResponse = Maybe.some(processed.content)
					assert(processed.content.isInstanceOf[FileByteSource], s"Expected FileByteSource staging above 64-byte threshold, got ${processed.content.getClass.getName}")
					val channel = processed.content.openChannel()
					try {
						val readBuffer = ByteBuffer.allocate(expectedBytes.length)
						while readBuffer.hasRemaining && channel.read(readBuffer) >= 0 do ()
						val eofRead = channel.read(ByteBuffer.allocate(1))
						assertEquals(eofRead, -1)
						assertEquals(readBuffer.array().toSeq, expectedBytes.toSeq)
					} finally {
						channel.close()
					}
				} finally {
					receivedResponse.foreach(source => try source.close() catch { case NonFatal(_) => () })
					client.close()
					if srvSock ne null then try srvSock.close() catch { case NonFatal(_) => () }
					try serverChannel.close() catch { case NonFatal(_) => () }
				}
			}
		}
	}

	test("ClusterCommandClient closes socket channel when concurrent shutdown rejects post-handshake sequencer handoff") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				val serverChannel = AsynchronousServerSocketChannel.open(serverGroup).bind(new InetSocketAddress("127.0.0.1", 0))
				val serverAddr = serverChannel.getLocalAddress
				val handshakeAckSent = new AtomicBoolean(false)
				val serverObservedEof = Promise[Boolean]()
				val acceptedSocketRef = new java.util.concurrent.atomic.AtomicReference[AsynchronousSocketChannel | Null](null)

				def watchEof(ch: AsynchronousSocketChannel): Unit = {
					val buf = ByteBuffer.allocate(64)
					ch.read(buf, null, new CompletionHandler[Integer, Null] {
						override def completed(bytesRead: Integer, attachment: Null): Unit = {
							if bytesRead < 0 then serverObservedEof.trySuccess(true)
							else watchEof(ch)
						}
						override def failed(exc: Throwable, attachment: Null): Unit = serverObservedEof.trySuccess(true)
					})
				}

				serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(ch: AsynchronousSocketChannel, att: Null): Unit = {
						acceptedSocketRef.set(ch)
						val rxCtx = new ChannelTransportContext(serverAddr, Maybe.empty, new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty))
						val tx = new PipelinedTransmitter[ClusterWireMessage](ch, rxCtx)
						val rx = new Receiver(ch, rxCtx, blockingIoExecutor = BlockingIoExecutor.Default)
						rx.receive[HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
							case ClientHandshake(_) =>
								handshakeAckSent.set(true)
								tx.transmit(HandshakeAck("node-1", ProtocolVersion.OF_THIS_PROJECT, 65536), ProtocolVersion.OF_THIS_PROJECT) { _ =>
									watchEof(ch)
								}(using clusterWireMessageSerializer)
							case _ =>
								try ch.close() catch { case NonFatal(_) => () }
						}(using handshakeRequestDeserializer)
					}
					override def failed(exc: Throwable, att: Null): Unit = ()
				})

				withChannelGroup { clientGroup =>
					val delegateSequencer = provider.provide("cmd-client-handshake-race")
					val closeTriggered = new AtomicBoolean(false)
					@volatile var closeClientHook: () => Unit = () => ()
					val interceptingSequencer = new InterceptingSchedulingDoer(
						delegateSequencer,
						() => {
							if handshakeAckSent.get() && closeTriggered.compareAndSet(false, true) then {
								closeClientHook()
								true
							} else {
								false
							}
						}
					)
					val config = Nio2ClusterCommandClientSdm.Config(
						transportConfig = ClusterBridgeConfig(
							channelGroup = Maybe.some(clientGroup),
							watchdogTickInterval = 60000L
						),
						commandTimeout = 5000L
					)
					val clientSdm = new TestClientSdm(interceptingSequencer, _ => serverAddr, config)
					val client = new clientSdm.ClusterCommandClient(ListSet("node-1"))
					closeClientHook = () => client.close()

					try {
						val resultPromise = Promise[clientSdm.Processed]()
						delegateSequencer.run {
							client.submit("cmd-race").andThen(resultPromise.success, resultPromise.failure)
						}
						assert(Await.result(serverObservedEof.future, 2.seconds), "Expected server to observe socket EOF after rejected post-handshake handoff")
					} finally {
						client.close()
						val accepted = acceptedSocketRef.get()
						if accepted ne null then try accepted.close() catch { case NonFatal(_) => () }
						try serverChannel.close() catch { case NonFatal(_) => () }
					}
				}
			}
		}
	}

	test("ClusterCommandClient keeps receiving pipelined replies after a synchronous subscriber throws") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				val server = new ScriptedParticipantServer("node-1", serverGroup, { (cmd, _, _) =>
					Maybe.some(ServerWireProtocolCdm.Processed(1L, s"ok-$cmd"))
				})
				val sequencer = provider.provide("cmd-client-sub-throw")
				val config = Nio2ClusterCommandClientSdm.Config(
					transportConfig = ClusterBridgeConfig(receiverTimeout = 5000L),
					commandTimeout = 1000L
				)
				val clientSdm = new TestClientSdm(sequencer, _ => server.address, config)
				val client = new clientSdm.ClusterCommandClient(ListSet("node-1"))

				try {
					val followUpPromise = Promise[clientSdm.Processed]()
					clientSdm.sequencer.run {
						client.submit("cmd-throw").andThen(_ => throw new RuntimeException("boom"), _ => ())
						client.submit("cmd-follow-up").andThen(followUpPromise.success, followUpPromise.failure)
					}
					assertEquals(Await.result(followUpPromise.future, 3.seconds), clientSdm.Processed(1L, "ok-cmd-follow-up"))
				} finally {
					client.close()
					server.close()
				}
			}
		}
	}

	test("ClusterCommandClient isolates per-message SerializationProblem without tearing down healthy in-flight session") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				val acceptedConnections = new AtomicInteger(0)
				val receivedRequests = new CopyOnWriteArrayList[(String, CommandAttemptFlag)]()
				val healthyArrivedLatch = new CountDownLatch(1)
				val releaseHealthyLatch = new CountDownLatch(1)
				val poisonSerializedLatch = new CountDownLatch(1)

				val serverChannel = AsynchronousServerSocketChannel.open(serverGroup).bind(new InetSocketAddress("127.0.0.1", 0))
				val serverAddr = serverChannel.getLocalAddress
				val openChannels = new CopyOnWriteArrayList[AsynchronousSocketChannel]()
				@volatile var serverClosed = false

				def serveRequests(ch: AsynchronousSocketChannel, rx: Receiver, tx: PipelinedTransmitter[ClusterWireMessage]): Unit = {
					if !serverClosed && ch.isOpen then {
						rx.receive[ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 0L, TimeUnit.MILLISECONDS) {
							case SubmitClientCommand(corrId, command, attemptFlag) =>
								receivedRequests.add((command, attemptFlag))
								if command == "cmd-healthy" then {
									healthyArrivedLatch.countDown()
									Thread.ofVirtual().start(() => {
										releaseHealthyLatch.await(5, TimeUnit.SECONDS)
										tx.transmit(SubmitClientCommandReply(corrId, ServerWireProtocolCdm.Processed(1L, "healthy-ok")), ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)
									})
								}
								serveRequests(ch, rx, tx)
							case _ =>
								try ch.close() catch { case NonFatal(_) => () }
						}(using clientRpcRequestDeserializer)
					}
				}

				def acceptLoop(): Unit = {
					if !serverClosed && serverChannel.isOpen then {
						serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
							override def completed(ch: AsynchronousSocketChannel, att: Null): Unit = {
								if !serverClosed then {
									acceptLoop()
									acceptedConnections.incrementAndGet()
									openChannels.add(ch)
									val rxCtx = new ChannelTransportContext(serverAddr, Maybe.empty, new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty))
									val tx = new PipelinedTransmitter[ClusterWireMessage](ch, rxCtx)
									val rx = new Receiver(ch, rxCtx, blockingIoExecutor = BlockingIoExecutor.Default)
									rx.receive[HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
										case ClientHandshake(_) =>
											tx.transmit(HandshakeAck("node-1", ProtocolVersion.OF_THIS_PROJECT, 65536), ProtocolVersion.OF_THIS_PROJECT) { _ => () }(using clusterWireMessageSerializer)
											serveRequests(ch, rx, tx)
										case _ =>
											try ch.close() catch { case NonFatal(_) => () }
									}(using handshakeRequestDeserializer)
								} else {
									try ch.close() catch { case NonFatal(_) => () }
								}
							}
							override def failed(exc: Throwable, att: Null): Unit = {
								if !serverClosed && serverChannel.isOpen then acceptLoop()
							}
						})
					}
				}
				acceptLoop()

				val strSer: Serializer[String] = summon
				object PoisonClientSdm extends Nio2ClusterCommandClientSdm, TestClientWireTypes {
					override val sequencer: SchedulingDoer = provider.provide("cmd-client-poison-isolation")
					override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
						commandTimeout = 1000L,
						initialRetryDelay = 50L,
						maxRetryDelay = 100L
					)
					override given clientCommandSerializer: Serializer[String] = (cmd: String, writer: Serializer.Writer) => {
						if cmd == "cmd-poison" then {
							poisonSerializedLatch.countDown()
							throw new Serializer.SerializationException(0, "poison command")
						}
						strSer.serialize(cmd, writer)
					}
					override def contactAddressOf(id: String): SocketAddress = serverAddr
				}
				val client = new PoisonClientSdm.ClusterCommandClient(ListSet("node-1"))

				try {
					val healthyPromise = Promise[PoisonClientSdm.Processed]()
					val poisonFailurePromise = Promise[Throwable]()
					PoisonClientSdm.sequencer.run {
						client.submit("cmd-healthy").andThen(healthyPromise.success, healthyPromise.failure)
					}
					assert(healthyArrivedLatch.await(3, TimeUnit.SECONDS), "Expected cmd-healthy to arrive on server")

					PoisonClientSdm.sequencer.run {
						client.submit("cmd-poison").andThen(
							res => poisonFailurePromise.failure(new AssertionError(s"Expected failure for cmd-poison, got $res")),
							err => poisonFailurePromise.success(err)
						)
					}
					assert(poisonSerializedLatch.await(3, TimeUnit.SECONDS), "Expected cmd-poison serializer to execute")
					Thread.sleep(100L)
					releaseHealthyLatch.countDown()

					assertEquals(Await.result(healthyPromise.future, 3.seconds), PoisonClientSdm.Processed(1L, "healthy-ok"))
					val poisonErr = Await.result(poisonFailurePromise.future, 3.seconds)
					assert(poisonErr.isInstanceOf[TimeoutException], s"Expected TimeoutException after poison retries, got $poisonErr")
					assertEquals(acceptedConnections.get(), 1)
					val healthyReceiveCount = {
						var count = 0
						val iter = receivedRequests.iterator()
						while iter.hasNext do {
							if iter.next()._1 == "cmd-healthy" then count += 1
						}
						count
					}
					assertEquals(healthyReceiveCount, 1)
				} finally {
					releaseHealthyLatch.countDown()
					client.close()
					serverClosed = true
					try serverChannel.close() catch { case NonFatal(_) => () }
					val iter = openChannels.iterator()
					while iter.hasNext do try iter.next().close() catch { case NonFatal(_) => () }
				}
			}
		}
	}

	test("ClusterCommandClient watchdog read timeout reports Client role label rather than Peer") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				val silentServer = new ScriptedParticipantServer("node-silent", serverGroup, { (_, _, _) =>
					Maybe.empty
				})
				val sequencer = provider.provide("cmd-client-watchdog-label")
				val config = Nio2ClusterCommandClientSdm.Config(
					transportConfig = ClusterBridgeConfig(receiverTimeout = 100L, watchdogTickInterval = 20L),
					commandTimeout = 600L,
					initialRetryDelay = 200L,
					maxRetryDelay = 200L
				)
				val clientSdm = new TestClientSdm(sequencer, _ => silentServer.address, config)
				val client = new clientSdm.ClusterCommandClient(ListSet("node-silent"))

				try {
					val failurePromise = Promise[Throwable]()
					clientSdm.sequencer.run {
						client.submit("cmd-watchdog").andThen(
							res => failurePromise.failure(new AssertionError(s"Expected TimeoutException, got $res")),
							err => failurePromise.success(err)
						)
					}
					val failure = Await.result(failurePromise.future, 5.seconds)
					assert(failure.isInstanceOf[TimeoutException], s"Expected TimeoutException, got $failure")
					val msg = String.valueOf(failure.getMessage)
					assert(msg.contains("Client read timed out"), s"Expected 'Client read timed out' in message, got: $msg")
					assert(!msg.contains("Peer read timed out"), s"Unexpected 'Peer read timed out' in message: $msg")
				} finally {
					client.close()
					silentServer.close()
				}
			}
		}
	}

	test("ClusterCommandClient closes staged ByteSource when client closes while Processed response is queued on sequencer") {
		SchedulingDoerProviderFixtures.allSchedulingProviders.head.withProvider { provider =>
			withChannelGroup { serverGroup =>
				trait StreamingWireTypes extends ConsensusWireTypesCdm {
					override type ParticipantId = String
					override type ClientId = String
					override type ClientCommand = String
					override type StateMachineResponse = ByteSource
					override def discardClientCommand(command: String): Unit = ()
				}
				object StreamingServerProtocolCdm extends BridgeWireProtocolCdm, StreamingWireTypes

				val stagedPathRef = new AtomicReference[Path | Null](null)
				val baseAllocator = new ByteSink.DefaultAllocator(inMemoryThreshold = 64)
				val trackingAllocator: ByteSink.Allocator = (expectedSize: Long) => {
					val sink = baseAllocator.allocate(expectedSize)
					sink match {
						case fbs: FileByteSink => stagedPathRef.set(fbs.path)
						case _ => ()
					}
					sink
				}

				val payloadBytes = Array.tabulate[Byte](512)(idx => (idx % 251).toByte)
				val requestArrivedLatch = new CountDownLatch(1)
				val sendReplyLatch = new CountDownLatch(1)
				val sequencerPausedLatch = new CountDownLatch(1)
				val releaseSequencerLatch = new CountDownLatch(1)
				val responseEnqueuedLatch = new CountDownLatch(1)

				val serverChannel = AsynchronousServerSocketChannel.open(serverGroup).bind(new InetSocketAddress("127.0.0.1", 0))
				val serverAddr = serverChannel.getLocalAddress
				val serverConnPromise = Promise[AsynchronousSocketChannel]()
				serverChannel.accept(null, new CompletionHandler[AsynchronousSocketChannel, Null] {
					override def completed(ch: AsynchronousSocketChannel, att: Null): Unit = serverConnPromise.trySuccess(ch)
					override def failed(exc: Throwable, att: Null): Unit = serverConnPromise.tryFailure(exc)
				})

				val delegateSequencer = provider.provide("cmd-client-queued-close")
				val interceptingSequencer = new InterceptingSchedulingDoer(
					delegateSequencer,
					() => {
						if sendReplyLatch.getCount == 0L then responseEnqueuedLatch.countDown()
						false
					}
				)

				object ClientSdm extends Nio2ClusterCommandClientSdm, StreamingWireTypes {
					override val sequencer: SchedulingDoer = interceptingSequencer
					override val clientConfig: Nio2ClusterCommandClientSdm.Config = Nio2ClusterCommandClientSdm.Config(
						transportConfig = ClusterBridgeConfig(
							inboundStagingAllocator = trackingAllocator,
							watchdogTickInterval = 60000L
						),
						commandTimeout = 5000L
					)
					override def contactAddressOf(id: String): SocketAddress = serverAddr
				}

				val client = new ClientSdm.ClusterCommandClient(ListSet("node-1"))
				var srvSock: AsynchronousSocketChannel | Null = null
				try {
					val resultPromise = Promise[ClientSdm.Processed]()
					delegateSequencer.run {
						client.submit("cmd-queued-close").andThen(resultPromise.success, resultPromise.failure)
					}

					srvSock = Await.result(serverConnPromise.future, 5.seconds)
					val rxCtx = new ChannelTransportContext(serverAddr, Maybe.empty, new ChannelId(ChannelOrigin.ACCEPTED, Maybe.empty))
					val tx = new PipelinedTransmitter[StreamingServerProtocolCdm.wireProtocol.ClusterWireMessage](srvSock, rxCtx)
					val rx = new Receiver(srvSock, rxCtx, blockingIoExecutor = BlockingIoExecutor.Default)

					rx.receive[StreamingServerProtocolCdm.wireProtocol.HandshakeRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
						case StreamingServerProtocolCdm.wireProtocol.ClientHandshake(_) =>
							tx.transmit(
								StreamingServerProtocolCdm.wireProtocol.HandshakeAck("node-1", ProtocolVersion.OF_THIS_PROJECT, 65536),
								ProtocolVersion.OF_THIS_PROJECT
							) { _ => () }(using StreamingServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
							rx.receive[StreamingServerProtocolCdm.wireProtocol.ClientRpcRequest](ProtocolVersion.OF_THIS_PROJECT, 5, TimeUnit.SECONDS) {
								case StreamingServerProtocolCdm.wireProtocol.SubmitClientCommand(corrId, _, _) =>
									requestArrivedLatch.countDown()
									Thread.ofVirtual().start(() => {
										sendReplyLatch.await(5, TimeUnit.SECONDS)
										val payload = new BufferByteSource(ByteBuffer.wrap(payloadBytes))
										tx.transmit(
											StreamingServerProtocolCdm.wireProtocol.SubmitClientCommandReply(corrId, StreamingServerProtocolCdm.Processed(1L, payload)),
											ProtocolVersion.OF_THIS_PROJECT
										) { _ => () }(using StreamingServerProtocolCdm.wireProtocol.clusterWireMessageSerializer)
									})
								case _ => ()
							}(using StreamingServerProtocolCdm.wireProtocol.clientRpcRequestDeserializer)
						case _ => ()
					}(using StreamingServerProtocolCdm.wireProtocol.handshakeRequestDeserializer)

					assert(requestArrivedLatch.await(3, TimeUnit.SECONDS), "Expected command to reach server")
					delegateSequencer.run {
						sequencerPausedLatch.countDown()
						releaseSequencerLatch.await(5, TimeUnit.SECONDS)
					}
					assert(sequencerPausedLatch.await(3, TimeUnit.SECONDS), "Expected sequencer worker to pause")
					sendReplyLatch.countDown()
					assert(responseEnqueuedLatch.await(3, TimeUnit.SECONDS), "Expected Processed response task to enqueue on sequencer")

					client.close()
					releaseSequencerLatch.countDown()

					val stagedPath = stagedPathRef.get()
					assert(stagedPath ne null, "Expected FileByteSink staged path to be created")
					val deadline = Deadline.now + 2.seconds
					while Files.exists(stagedPath) && deadline.hasTimeLeft() do Thread.sleep(10L)
					assert(!Files.exists(stagedPath), s"Expected staged file $stagedPath to be deleted when closing while response was queued")
				} finally {
					releaseSequencerLatch.countDown()
					sendReplyLatch.countDown()
					client.close()
					if srvSock ne null then try srvSock.close() catch { case NonFatal(_) => () }
					try serverChannel.close() catch { case NonFatal(_) => () }
				}
			}
		}
	}
}
