package readren.consensus
package nio2

import munit.FunSuite
import readren.consensus.protocol.*
import readren.nexus.cluster.serialization.CommonSerializers
import readren.nexus.cluster.serialization.CommonSerializers.given
import readren.sequencer.SchedulingDoer

import java.net.{InetSocketAddress, SocketAddress}
import java.util.Comparator
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.reflect.ClassTag

class WakeUpSchedulingTest extends FunSuite with SchedulingDoerProviderSuiteSupport {

	private val strSer: readren.nexus.cluster.serialization.Serializer[String] = summon
	private val strDeser: readren.nexus.cluster.serialization.Deserializer[String] = summon

	private class TestSdm(schedulingDoerProvider: SchedulingDoerProvider) extends Nio2ClusterBridgeCdm {
		override type ParticipantId = String
		override val participantIdComparator: Comparator[ParticipantId] = Ordering.String
		override type ClientId = String
		override type ClientCommand = String
		override def discardClientCommand(command: ClientCommand): Unit = ()
		override type StateMachineResponse = String

		override val sequencer: SchedulingDoer = schedulingDoerProvider.provide("test-sequencer")

		override given participantIdSerializer: readren.nexus.cluster.serialization.Serializer[ParticipantId] = strSer
		override given participantIdDeserializer: readren.nexus.cluster.serialization.Deserializer[ParticipantId] = strDeser
		override given clientCommandSerializer: readren.nexus.cluster.serialization.Serializer[ClientCommand] = strSer
		override given clientCommandDeserializer: readren.nexus.cluster.serialization.Deserializer[ClientCommand] = strDeser
		override given stateMachineResponseSerializer: readren.nexus.cluster.serialization.Serializer[StateMachineResponse] = strSer
		override given stateMachineResponseDeserializer: readren.nexus.cluster.serialization.Deserializer[StateMachineResponse] = strDeser

		override def contactAddressOf(id: ParticipantId): SocketAddress = new InetSocketAddress("127.0.0.1", 0)
		override def localBindAddress: SocketAddress = new InetSocketAddress("127.0.0.1", 0)

		override val bridgeConfig: ClusterBridgeConfig = ClusterBridgeConfig(
			replicationLoopRetryDelay = 50L,
			unreachableFollowersRetryDelay = 200L
		)
	}

	testWithSchedulingProvider("requestWakeUp triggers callback within sequencer after configured delay") { schedulingDoerProvider =>
		val sdm = new TestSdm(schedulingDoerProvider)
		val bridge = new sdm.Nio2ClusterBridge("node-1")
		try {
			val latch = new CountDownLatch(1)
			var executedInSequence = false

			sdm.sequencer.run {
				bridge.requestWakeUp(WakeUpReason.ReplicationLoopRetry, 0, () => {
					executedInSequence = sdm.sequencer.isInSequence
					latch.countDown()
				})
			}

			val triggered = latch.await(2, TimeUnit.SECONDS)
			assert(triggered, "Wake-up callback was not triggered within timeout")
			assert(executedInSequence, "Wake-up callback was not executed within sequencer thread")
		} finally {
			bridge.close()
		}
	}

	testWithSchedulingProvider("requestWakeUp token cancels pending callback") { schedulingDoerProvider =>
		val sdm = new TestSdm(schedulingDoerProvider)
		val bridge = new sdm.Nio2ClusterBridge("node-1")
		try {
			val latch = new CountDownLatch(1)
			var wasExecuted = false

			sdm.sequencer.run {
				val token = bridge.requestWakeUp(WakeUpReason.UnreachableFollowersRetry, 0, () => {
					wasExecuted = true
					latch.countDown()
				})
				token.cancel()
			}

			val triggered = latch.await(500, TimeUnit.MILLISECONDS)
			assert(!triggered, "Cancelled wake-up callback should not have been triggered")
			assert(!wasExecuted, "wasExecuted should remain false after token cancellation")
		} finally {
			bridge.close()
		}
	}
}
