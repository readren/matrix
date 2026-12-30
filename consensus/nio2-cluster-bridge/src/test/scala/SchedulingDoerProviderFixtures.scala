package readren.consensus
package bridge.nio2

import munit.{FunSuite, Location}
import readren.sequencer.providers.{CooperativeContainedPollingSchedulerDp, CooperativeFlatPollingSchedulerDp, CooperativeHierarchicalPollingSchedulerDp, CooperativeLocalPollingSchedulerDp, CooperativeShardedPollingSchedulerDp, CooperativeThreadDrivenSchedulerDp, ShutdownAble, StandardSchedulingDp}
import readren.sequencer.{Doer, DoerProvider, SchedulingDoer}

import java.util.concurrent.TimeUnit

/** Shared type alias for any shutdown-able [[DoerProvider]] supplying [[SchedulingDoer]] instances keyed by string tags. */
type SchedulingDoerProvider = DoerProvider[SchedulingDoer] { type Tag = String } & ShutdownAble

/** Factory pairing a human-readable provider name with a lifecycle-managed constructor for a [[SchedulingDoerProvider]]. */
final case class SchedulingDoerProviderFactory(name: String, createProvider: () => SchedulingDoerProvider) {

	/** Creates a fresh [[SchedulingDoerProvider]], passes it to `body`, and shuts it down afterward. */
	def withProvider[A](body: SchedulingDoerProvider => A): A = {
		val provider = createProvider()
		try body(provider)
		finally {
			provider.shutdown()
			provider.awaitTermination(5, TimeUnit.SECONDS)
		}
	}
}

/** Registry of all production-intended scheduling [[DoerProvider]] implementations used across cluster bridge test suites. */
object SchedulingDoerProviderFixtures {

	private val printUnhandledException: (Doer, Throwable) => Unit = (_, exception) => exception.printStackTrace()

	val allSchedulingProviders: List[SchedulingDoerProviderFactory] = List(
		SchedulingDoerProviderFactory(
			"CooperativeLocalPollingSchedulerDp",
			() => new CooperativeLocalPollingSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"CooperativeContainedPollingSchedulerDp",
			() => new CooperativeContainedPollingSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"CooperativeShardedPollingSchedulerDp",
			() => new CooperativeShardedPollingSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"CooperativeFlatPollingSchedulerDp",
			() => new CooperativeFlatPollingSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"CooperativeHierarchicalPollingSchedulerDp",
			() => new CooperativeHierarchicalPollingSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"CooperativeThreadDrivenSchedulerDp",
			() => new CooperativeThreadDrivenSchedulerDp.Impl(unhandledExceptionReporter = printUnhandledException)
		),
		SchedulingDoerProviderFactory(
			"StandardSchedulingDp",
			() => new StandardSchedulingDp.Impl(unhandledExceptionReporter = printUnhandledException)
		)
	)
}

/** Mixin for MUnit suites that parameterizes [[DoerProvider]]-dependent tests over all scheduling providers in [[SchedulingDoerProviderFixtures.allSchedulingProviders]]. */
trait SchedulingDoerProviderSuiteSupport { self: FunSuite =>

	/** Registers one test case per scheduling provider, managing provider startup and shutdown around `body`. */
	protected def testWithSchedulingProvider(name: String)(body: SchedulingDoerProvider => Unit)(using Location): Unit = {
		for providerFactory <- SchedulingDoerProviderFixtures.allSchedulingProviders do {
			test(s"[${providerFactory.name}] $name") {
				providerFactory.withProvider(body)
			}
		}
	}

	/** Registers one test case per scheduling provider, passing the [[SchedulingDoerProviderFactory]] so multi-iteration tests can manage fresh provider instances per sub-scenario. */
	protected def testWithEachSchedulingProvider(name: String)(body: SchedulingDoerProviderFactory => Unit)(using Location): Unit = {
		for providerFactory <- SchedulingDoerProviderFixtures.allSchedulingProviders do {
			test(s"[${providerFactory.name}] $name") {
				body(providerFactory)
			}
		}
	}
}
