package readren.sequencer

import CausalFence.{ARRIVED_AFTER, ROLLBACK_APPLIED, ROLLBACK_IGNORED, RollbackApplication}
import GeneratorsForDoerTests.*

import org.scalacheck.effect.PropF
import org.scalacheck.{Arbitrary, Gen}
import readren.common.Maybe

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Promise
import scala.reflect.ClassTag
import scala.util.{Failure, Success}

trait CausalFenceTests[D <: Doer : ClassTag] { self: DoerProviderTestBase[D] =>

	test("CausalFence: multiple stepped advances should serialize and commit in order") {
		val generators = getGenerators
		import generators.*

		PropF.forAllNoShrinkF { (initial: Int, updater: Int => Capture[Int]) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			val fence = CausalFence[Int, doer.type](doer)(initial)

			def loop(currentValue: Int, repetition: Int): Unit = {
				if repetition == 9 then promise.trySuccess(())
				else {
					updater(currentValue).triggerHardy(true) { expectedNextState =>
						val advanceCapture = fence.advance[Int] { previousValue =>
							if previousValue != currentValue then break(s"repetition #$repetition mismatch")
							updater(previousValue)
						}
						advanceCapture.triggerCallbacks(true)(
							actualNextSuccessfulState => {
								if expectedNextState.fold(_ => true, _ != actualNextSuccessfulState) then break(s"Expected: $expectedNextState, got: Success($actualNextSuccessfulState)")
								else loop(actualNextSuccessfulState, repetition + 1)
							},
							actualNextFaultyState => {
								if expectedNextState.fold(_ !=== actualNextFaultyState, _ => true) then break(s"Expected: $expectedNextState, got: Failure($actualNextFaultyState)")
								else promise.trySuccess(())
							}
						)
					}
				}
			}

			run(loop(initial, 0))
			gate
		}
	}

	test("CausalFence: multiple simultaneous advances should serialize and commit in order") {
		val generators = getGenerators
		import generators.*

		PropF.forAllNoShrinkF(
			smallIntGen,
			Gen.function1[Int, Capture[Int]](genSuccessfulCapture[Int]())
		) { (initial, updater) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			run {
				val fence = CausalFence[Int, doer.type](doer)(initial)

				val actualSteps = for i <- 0 to 9 yield fence.advance(updater)

				def loop(previousState: Int, repetition: Int): Task[List[Int]] = {
					if repetition > 9 then Task_ready(Nil)
					else for {
						nextState <- updater(previousState)
						followingStates <- loop(nextState, repetition + 1)
					} yield nextState :: followingStates
				}

				val expectedResultsTask = loop(initial, 0)

				for {
					actualResults <- doer.Task_sequenceToArray(actualSteps)
					expectedResults <- expectedResultsTask
				} do {
					if actualResults.toList != expectedResults then break(s"expected:${expectedResults.mkString(", ")}, actual:${actualResults.mkString(", ")}")
					else promise.trySuccess(())
				}
			}
			gate
		}
	}

	test("CausalFence - synchronous consumer ordering and anchor freshness: synchronous consumers see up‑to‑date state deterministically - using hoping tasks to avoid stack overflow (much faster than the version that uses random delays below)") {
		val generators = getGenerators
		import generators.*

		def buildHopingMono(serial: Int, hops: Int): Mono[Int] = {
			if hops <= 0 then Task_ready(serial)
			else Captor[Int]().seizeWith(buildHopingMono(serial, hops - 1), false)
		}

		type PrimaryState = (pathId: Int, serial: Int)
		val initialState: PrimaryState = (0, 0)
		PropF.forAllF(
			for {
				swarmSize <- Gen.choose(1, 9)
				hopsHead <- Gen.choose(0, 9)
				hopsTail <- Gen.listOfN(99, Gen.choose(0, 9))
			} yield (swarmSize, hopsHead, hopsTail)
		) { (swarmSize: Int, hopsHead: Int, hopsTail: List[Int]) =>
			val hopsList = hopsHead :: hopsTail
			val topSerial = hopsList.size

			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			val fence = CausalFence[PrimaryState, doer.type](doer)(initialState)
			var derivedSerial: Int = 0

			def path(pathId: Int): Capture[PrimaryState] = {
				var hasAdvanced = false
				for {
					nextState <- {
						fence.advanceIf { (previous: PrimaryState) =>
							if previous.serial >= topSerial then Maybe.empty
							else {
								val commitedAtStart: PrimaryState = fence.committedState.getOrElse(break(s"Unexpected failing state at updater start: ${fence.committedState}"))
								val mono = buildHopingMono(previous.serial + 1, hopsList(previous.serial))
									.map(newSerial => (pathId, newSerial))
									.andThen { nextState =>
										val committedAtEnd = fence.committedState.getOrElse(break(s"Unexpected failing state at updater end: ${fence.committedState}"))
										if commitedAtStart.serial != committedAtEnd.serial then break(s"In the interval between the updater passed to `advance` is called and the Mono it returns completes, no other updater is started; and that is not happening.")
									}
								hasAdvanced = true
								Maybe.some(mono)
							}
						}
					}
					anchoredState <- {
						val committedState = fence.committedState.getOrElse(break(s"The Capture returned by advanceIf yielded an unexpected failing state: ${fence.committedState}"))
						if hasAdvanced && nextState.pathId != pathId then break(s"A consumer subscribed to the Capture returned by `advance` should see the state to which the advance transitioned to; and is not happening: pathId=$pathId, actual: ${nextState.pathId}")
						else if derivedSerial > nextState.serial then break(s"Consumers subscribed immediately (in a synchronously coupled manner) to the `Capture` returned by `advance`, should be executed in order of subscription before any other consumer, even before the updaters passed to subsequent calls to advance; and is not happening.")
						else if nextState.serial != committedState.serial then break(s"A consumer subscribed immediately (in a synchronously coupled manner) to the Capture returned by `advance` should see the up-to-date state; and is not happening: current=$nextState, commited=$committedState")
						else derivedSerial = nextState.serial
						fence.causalAnchor()
					}
					recursiveState <- {
						val committedState = fence.committedState.getOrElse(break(s"The Capture returned by causalAnchor yielded an unexpected failing state: ${fence.committedState}"))
						if anchoredState.serial != committedState.serial then break(s"A consumer subscribed immediately (in a synchronously coupled manner) to the `Capture` returned by `causalAnchor` should see the the up-to-date state; and is not happening: current=$anchoredState, commited=${fence.committedState}")
						if nextState.serial < topSerial then path(pathId)
						else fence.committed
					}
				} yield {
					val committedState = fence.committedState.getOrElse(break(s"The Capture returned by `committed` yielded an unexpected failing state: ${fence.committedState}"))
					if recursiveState.serial != committedState.serial then break(s"followingState=$recursiveState, commited=${fence.committedState}")
					recursiveState
				}
			}

			val swarm: Seq[Mono[PrimaryState]] = Seq.tabulate(swarmSize) { n => doer.Capture_defer(() => path(n)) }
			val checks = for array <- doer.Task_sequenceToArray(swarm) yield promise.trySuccess(())
			checks.triggerAndForget()
			gate
		}
	}

	test("CausalFence - synchronous consumer ordering and anchor freshness: synchronous consumers see up‑to‑date state deterministically - using random delays (very slow)") {
		val generators = getGenerators
		import generators.*

		type PrimaryState = (pathId: Int, serial: Int)
		val initialState: PrimaryState = (0, 0)
		val topSerial = 99
		PropF.forAllF(Gen.choose(1, 9), Gen.oneOf(true, false)) { (swarmSize: Int, syncOnly: Boolean) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			val fence = CausalFence[PrimaryState, doer.type](doer)(initialState)
			var derivedSerial: Int = 0

			def path(pathId: Int): Capture[PrimaryState] = {
				for {
					nextState <- {
						fence.advance { (previous: PrimaryState) =>
							val commitedAtStart: PrimaryState = fence.committedState.getOrElse(break(s"Unexpected failing state at updater start: ${fence.committedState}"))
							val monoGenerator: Gen[Mono[Int]] = genSuccessfulMonoFrom(previous.serial + 1, syncOnly)
							val randomMono: Mono[Int] = monoGenerator.sample.get
							randomMono.map(newSerial => (pathId, newSerial))
								.andThen { nextState =>
									val committedAtEnd = fence.committedState.getOrElse(break(s"Unexpected failing state at updater end: ${fence.committedState}"))
									if commitedAtStart.serial != committedAtEnd.serial then break(s"In the interval between the updater passed to `advance` is called and the Task it returns completes, no other updater is started; and that is not happening.")
								}
						}
					}
					anchoredState <- {
						val committedState = fence.committedState.getOrElse(break(s"The Capture returned by advanceIf yielded an unexpected failing state: ${fence.committedState}"))
						if nextState.pathId != pathId then break(s"A consumer subscribed to the Capture returned by `advance` should see the state to which the advance transitioned to; and is not happening: pathId=$pathId, actual: ${nextState.pathId}")
						else if derivedSerial > nextState.serial then break(s"Consumers subscribed immediately (in a synchronously coupled manner) to the `Capture` returned by `advance`, should be executed in order of subscription before any other consumer, even before the updaters passed to subsequent calls to advance; and is not happening.")
						else if nextState.serial != committedState.serial then break(s"A consumer subscribed immediately (in a synchronously coupled manner) to the Capture returned by `advance` should see the up-to-date state; and is not happening: current=$nextState, commited=$committedState")
						else derivedSerial = nextState.serial
						fence.causalAnchor()
					}
					recursiveState <- {
						val committedState = fence.committedState.getOrElse(break(s"The Capture returned by causalAnchor yielded an unexpected failing state: ${fence.committedState}"))
						if anchoredState.serial != committedState.serial then break(s"A consumer subscribed immediately (in a synchronously coupled manner) to the `Capture` returned by `causalAnchor` should see the the up-to-date state; and is not happening: current=$anchoredState, commited=${fence.committedState}")
						if nextState.serial < topSerial then path(pathId)
						else fence.committed
					}
				} yield {
					val committedState = fence.committedState.getOrElse(break(s"The Capture returned by `committed` yielded an unexpected failing state: ${fence.committedState}"))
					if recursiveState.serial != committedState.serial then break(s"followingState=$recursiveState, commited=${fence.committedState}")
					recursiveState
				}
			}

			val swarm: Seq[Mono[PrimaryState]] = Seq.tabulate(swarmSize) { n => Capture_defer(() => path(n)) }
			val checks = for array <- doer.Task_sequenceToArray(swarm) yield promise.trySuccess(())
			checks.triggerAndForget()
			gate
		}
	}

	test("CausalFence: `advance` should either, skip transitions if failed, or commit updated state if successful") {
		val generators = getGenerators
		import generators.*

		PropF.forAllNoShrinkF { (expectedState0: Int, firstUpdater: Int => Mono[Int], secondUpdater: Int => Mono[Int]) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			run {
				val fence = CausalFence[Int, doer.type](doer)(expectedState0)

				fence.advance(firstUpdater)

				fence.advance(secondUpdater).subscribeSyncCallbacks(
					actualState2 => firstUpdater(expectedState0).subscribeSyncCallbacks(
						expectedState1 => secondUpdater(expectedState1).subscribeSyncCallbacks(
							expectedState2 => {
								if actualState2 != expectedState2 then break(s"Unexpected final state: actual=$actualState2, expected=$expectedState2")
								else promise.trySuccess(())
							},
							expectedFailure2 => break(s"Unexpected final state: actual=$actualState2, expected=$expectedFailure2")
						),
						expectedFailure1 => break(s"Unexpected final state: actual=$actualState2, expected=$expectedFailure1")
					),
					actualFailure2 => firstUpdater(expectedState0).subscribeSyncCallbacks(
						expectedState1 => secondUpdater(expectedState1).subscribeSyncCallbacks(
							expectedState2 => break(s"Unexpected final state: actual=$actualFailure2, expected=$expectedState2"),
							expectedFailure2 => {
								if actualFailure2 !=== expectedFailure2 then break(s"Unexpected final state: actual=$actualFailure2, expected=$expectedFailure2")
								else promise.trySuccess(())
							},
						),
						expectedFailure1 => {
							if actualFailure2 !=== expectedFailure1 then break(s"Unexpected final state: actual=$actualFailure2, expected=$expectedFailure1")
							else promise.trySuccess(())
						}
					)
				)
			}
			gate
		}
	}

	test("CausalFence: rollback before commit should be applied") {
		val generators = getGenerators
		import generators.*

		type PrimaryState = Int
		PropF.forAllNoShrinkF { (expectedInitialState: PrimaryState, updater: PrimaryState => Mono[PrimaryState]) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			run {
				val fence = CausalFence[PrimaryState, doer.type](doer)(expectedInitialState)

				fence.advanceSpeculatively { (actualInitialState, rba) =>
					def doTheRollback(): Unit = {
						rba.rollback(
							true,
							new CompletionObserver[PrimaryState] {
								override def onSuccess(actualFinalSuccessState: PrimaryState, rollbackApplication: OriginId): Unit = {
									if rollbackApplication != ROLLBACK_APPLIED then break("The rollback's CompletionObserver was told that the rollback was not applied despite it should")
									else if actualFinalSuccessState != expectedInitialState then break("The rollback's CompletionObserver was told that the previous state wasn't restored despite it should")
								}

								override def onError(e: Throwable, rollbackApplication: OriginId): Unit = break("The rollback's CompletionObserver was told that the previous state is a failure despite it isn't")
							}
						)
					}

					updater(actualInitialState).andThen(
						_ => doTheRollback(),
						_ => doTheRollback()
					)
				}.subscribeSyncCallbacks(
					actualFinalSuccessState => if actualFinalSuccessState != expectedInitialState then break("The `Capture` returned by `advanceSpeculatively` yielded an unexpected value"),
					_ => break("The `Capture` returned by `advanceSpeculatively` received a sticking/failure state despite it shouldn't")
				)

				fence.causalAnchor(new CompletionObserver[PrimaryState] {
					override def onSuccess(actualSuccessfulState: PrimaryState, application: RollbackApplication): Unit = {
						if actualSuccessfulState != expectedInitialState then break("The `causalAnchor`'s CompletionObserver received an unexpected value")
					}

					override def onError(e: Throwable, originId: OriginId): Unit = break("The causal anchor`s CompletionObserver received a sticking/failure state despite it shouldn't")
				}
				).subscribeSyncCallbacks(
					actualSuccessfulState => if actualSuccessfulState != expectedInitialState then break("The `Capture` returned by `causalAnchor` yielded an unexpected value"),
					_ => break("The `Capture` returned by `causalAnchor` captured an error and it shouldn't")
				)

				fence.committed.subscribeSyncCallbacks(
					actualCommitted => {
						if actualCommitted != expectedInitialState then break("The `Capture` returned by `committed` captured an unexpected value")
						else promise.trySuccess(())
					},
					_ => break("The `Capture` returned by `committed` captured an error and it shouldn't")
				)
			}
			gate
		}
	}

	test("Generators: random functions are deterministic") {
		val generators = getGenerators
		import generators.*

		type PrimaryState = Int
		PropF.forAllNoShrinkF { (state0: PrimaryState, updater: PrimaryState => Mono[PrimaryState]) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			updater(state0).triggerHardy(false) { state1A =>
				updater(state0).triggerHardy(true) { state1B =>
					if state1A !=== state1B then break("not deterministic")
					else promise.trySuccess(())
				}

			}
			gate
		}
	}

	test("CausalFence: rollback after commit should be ignored") {
		val generators = getGenerators
		import generators.*

		type PrimaryState = Int
		PropF.forAllNoShrinkF { (initialState: PrimaryState, updater: PrimaryState => Mono[PrimaryState]) =>
			val promise = Promise[Unit]()

			given Promise[Unit] = promise

			doer.executeSequentially { () =>
				try {
					updater(initialState).triggerHardy(false) { expectedFinalState =>
						println(s"Begin: expectedFinalState=$expectedFinalState")

						val fence = CausalFence[PrimaryState, doer.type](doer)(initialState)

						fence.advanceSpeculatively { (actualInitialState, rba) =>
							def doTheRollback(): Unit = {
								run {
									rba.rollback(
										true,
										new CompletionObserver[PrimaryState] {
											override def onSuccess(actualFinalSuccessState: PrimaryState, rollbackApplication: OriginId): Unit = {
												if rollbackApplication != ROLLBACK_IGNORED then break("The rollback's CompletionObserver was told that the rollback wasn't ignored despite it should")
												else if expectedFinalState.fold(_ => true, _ != actualFinalSuccessState) then break("The rollback's CompletionObserver received an unexpected primary state")
											}

											override def onError(actualFinalFailureState: Throwable, rollbackApplication: OriginId): Unit = {
												if rollbackApplication != ROLLBACK_IGNORED then break("The rollback's CompletionObserver was told that the rollback wasn't ignored despite it should")
												else if expectedFinalState.fold(_ !=== actualFinalFailureState, _ => true) then break("The rollback's CompletionObserver received an unexpected primary state")
											}
										}
									)
								}
							}

							updater(actualInitialState).andThen(
								_ => doTheRollback(),
								_ => doTheRollback()
							)
						}.triggerHardy(true) { actualFinalState =>
							if actualFinalState !=== expectedFinalState then break(s"The `Capture` returned by `advanceSpeculatively` received an unexpected state")

							fence.causalAnchor(new CompletionObserver[PrimaryState] {
								override def onSuccess(actualFinalSuccessState: PrimaryState, originId: OriginId): Unit = {
									if expectedFinalState.fold(_ => true, _ != actualFinalSuccessState) then break("The `causalAnchor`'s CompletionObserver received an unexpected value")
								}

								override def onError(actualFinalErrorState: Throwable, originId: OriginId): Unit = {
									if expectedFinalState.fold(_ !=== actualFinalErrorState, _ => true) then break("The `causalAnchor`'s CompletionObserver received an unexpected value")
								}
							}).subscribeHardy(true) { actualAnchor =>
								if actualAnchor !=== expectedFinalState then break("The capturer returned by `causalAnchor` yielded an unexpected value")
							}

							fence.committed.subscribeHardy(true) { actualCommitedState =>
								if actualCommitedState !=== expectedFinalState then break(s"The capturer returned by `committed` yielded an unexpected value: expected=$expectedFinalState, got=$actualCommitedState")
								else promise.trySuccess(())
							}
						}
					}
				} catch {
					case cause: Throwable => promise.tryFailure(cause)
				}
			}
			gate
		}
	}

	test("CausalFence: causalAnchor CompletionObserver sees anchored committedState before queued downstream advance commits") {
		val generators = getGenerators
		import generators.*

		final class StateBox(val label: String)
		val promise = Promise[Unit]()
		given Promise[Unit] = promise

		val s0 = new StateBox("s0")
		val s1 = new StateBox("s1")
		val s2 = new StateBox("s2")

		run {
			val fence = CausalFence[StateBox, doer.type](doer)(s0)
			val asyncStep = Captor[StateBox]()
			fence.advance(_ => asyncStep)

			var observerCalled = false
			var directSubscriberCalled = false
			val anchorCapture = fence.causalAnchor(new CompletionObserver[StateBox] {
				override def onSuccess(anchoredState: StateBox, originId: OriginId): Unit = {
					observerCalled = true
					if originId != ARRIVED_AFTER then break(s"Expected ARRIVED_AFTER, got $originId")
					else if directSubscriberCalled then break("CompletionObserver ran after direct causalAnchor subscriber")
					else if anchoredState ne s1 then break(s"Expected anchored state s1, got ${anchoredState.label}")
					else if !fence.committedState.is(s1) then break(s"Expected fence.committedState to be s1 inside CompletionObserver, got ${fence.committedState}")
				}

				override def onError(e: Throwable, originId: OriginId): Unit = break(s"Unexpected error in causalAnchor observer: $e")
			})

			anchorCapture.subscribeSyncCallbacks(
				anchoredState => {
					directSubscriberCalled = true
					if !observerCalled then break("Direct causalAnchor subscriber ran before CompletionObserver")
					else if (anchoredState ne s1) || !fence.committedState.is(s1) then break(s"Expected anchored state s1 in direct subscriber, got ${anchoredState.label} / ${fence.committedState}")
				},
				err => break(s"Unexpected error in direct causalAnchor subscriber: $err")
			)

			// Enqueue a synchronous advance producing a distinct StateBox instance directly behind the causalAnchor.
			fence.advance(_ => Task_ready(s2)).subscribeSyncCallbacks(
				finalState => {
					if !observerCalled || !directSubscriberCalled then break("Expected CompletionObserver and direct subscriber to run before downstream advance completed")
					else if (finalState ne s2) || !fence.committedState.is(s2) then break("Downstream advance did not commit s2")
					else promise.trySuccess(())
				},
				err => break(s"Unexpected failure in downstream advance: $err")
			)

			// Complete the first async step on a subsequent turn so subscribers execute against the queued chain.
			doer.executeSequentially(() => asyncStep.captureSync(s1))
		}
		gate
	}

	test("CausalFence: applied rollback updates committedState and isEmpty, and late speculative completion does not regress committedState") {
		val generators = getGenerators
		import generators.*

		final class StateBox(val label: String)
		val promise = Promise[Unit]()
		given Promise[Unit] = promise

		val s0 = new StateBox("s0")
		val s1 = new StateBox("s1")
		val s2 = new StateBox("s2")

		run {
			val fence = CausalFence[StateBox, doer.type](doer)(s0)
			val speculativeStep = Captor[StateBox]()
			var rollbackAccessor: fence.RollbackAccessor[StateBox] = null
			val speculativeCapture = fence.advanceSpeculatively { (_, rba) =>
				rollbackAccessor = rba
				speculativeStep
			}

			if rollbackAccessor.stepCapture ne speculativeCapture then break("Expected rollbackAccessor.stepCapture to match advanceSpeculatively Capture")
			else if rollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be false while speculative step is pending")
			else {
				var rollbackObserved = false
				rollbackAccessor.rollback(
					isWithinDoSerEx = true,
					new CompletionObserver[StateBox] {
						override def onSuccess(state: StateBox, originId: OriginId): Unit = {
							rollbackObserved = true
							if originId != ROLLBACK_APPLIED then break(s"Expected ROLLBACK_APPLIED, got $originId")
							else if state ne s0 then break(s"Expected restored state s0, got ${state.label}")
							else if !fence.committedState.is(s0) then break(s"Expected fence.committedState to be s0 inside applied rollback observer, got ${fence.committedState}")
							else if !fence.isEmpty then break("Expected fence.isEmpty to be true once rollback settled the tail step")
							else if !rollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be true inside applied rollback observer when no successor is queued")
						}

						override def onError(e: Throwable, originId: OriginId): Unit = break(s"Unexpected error in applied rollback observer: $e")
					}
				)

				if !rollbackObserved then break("Expected rollback observer to execute synchronously")
				else if !fence.isEmpty || !fence.committedState.is(s0) then break("Expected fence to be empty at s0 immediately after applied rollback while speculativeStep is still pending")
				else {
					fence.advance(_ => Task_ready(s2)).subscribeSyncCallbacks(
						_ => {
							if !fence.isEmpty || !fence.committedState.is(s2) then break("Downstream advance did not settle at s2")
							else if rollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be false after downstream advance committed")
							else {
								// Late settlement of the abandoned speculative Mono must not regress committedState or isEmpty.
								speculativeStep.captureSync(s1)
								if !fence.isEmpty || !fence.committedState.is(s2) then break("Late speculative captureSync regressed fence state after rollback and downstream advance")
								else {
									val fence2 = CausalFence[StateBox, doer.type](doer)(s0)
									val speculativeFailStep = Captor[StateBox]()
									var rba2: fence2.RollbackAccessor[StateBox] = null
									fence2.advanceSpeculatively { (_, r) =>
										rba2 = r
										speculativeFailStep
									}
									rba2.rollback(isWithinDoSerEx = true)
									fence2.advance(_ => Task_ready(s2)).subscribeSyncCallbacks(
										_ => {
											speculativeFailStep.trapSync(new RuntimeException("late speculative failure"))
											if !fence2.isEmpty || !fence2.committedState.is(s2) then break("Late speculative trapSync regressed fence2 state")
											else promise.trySuccess(())
										},
										err => break(s"Unexpected failure in fence2 downstream advance: $err")
									)
								}
							}
						},
						err => break(s"Unexpected failure in downstream advance: $err")
					)
				}
			}
		}
		gate
	}

	test("CausalFence: ignored rollback after downstream advance does not regress committedState or isEmpty") {
		val generators = getGenerators
		import generators.*

		final class StateBox(val label: String)
		val promise = Promise[Unit]()
		given Promise[Unit] = promise

		val s0 = new StateBox("s0")
		val s1 = new StateBox("s1")
		val s2 = new StateBox("s2")

		run {
			val fence = CausalFence[StateBox, doer.type](doer)(s0)
			val speculativeStep = Captor[StateBox]()
			var rollbackAccessor: fence.RollbackAccessor[StateBox] = null
			fence.advanceSpeculatively { (_, rba) =>
				rollbackAccessor = rba
				speculativeStep
			}

			speculativeStep.captureSync(s1)
			fence.advance(_ => Task_ready(s2)).subscribeSyncCallbacks(
				_ => {
					var ignoredObserved = false
					rollbackAccessor.rollback(
						isWithinDoSerEx = true,
						new CompletionObserver[StateBox] {
							override def onSuccess(state: StateBox, originId: OriginId): Unit = {
								ignoredObserved = true
								if originId != ROLLBACK_IGNORED then break(s"Expected ROLLBACK_IGNORED, got $originId")
								else if state ne s1 then break(s"Expected settled step state s1, got ${state.label}")
							}

							override def onError(e: Throwable, originId: OriginId): Unit = break(s"Unexpected error in ignored rollback observer: $e")
						}
					)
					if !ignoredObserved then break("Expected ignored rollback observer to execute")
					else if rollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be false after downstream advance")
					else if !fence.isEmpty || !fence.committedState.is(s2) then break("Ignored rollback regressed fence state after downstream advance")
					else promise.trySuccess(())
				},
				err => break(s"Unexpected failure in downstream advance: $err")
			)
		}
		gate
	}

	test("CausalFence: applied rollback CompletionObserver runs after direct subscribers and downstream advances, and isSettledAtFenceTail reports false when a successor is queued") {
		val generators = getGenerators
		import generators.*

		final class StateBox(val label: String)
		val promise = Promise[Unit]()
		given Promise[Unit] = promise

		val s0 = new StateBox("s0")
		val s2 = new StateBox("s2")

		run {
			// Part 1: Synchronous downstream advance queued behind the rolled-back speculative step.
			val syncFence = CausalFence[StateBox, doer.type](doer)(s0)
			val syncSpeculativeStep = Captor[StateBox]()
			var syncRollbackAccessor: syncFence.RollbackAccessor[StateBox] = null
			val syncStepCapture = syncFence.advanceSpeculatively { (_, rba) =>
				syncRollbackAccessor = rba
				syncSpeculativeStep
			}

			val syncOrder = scala.collection.mutable.ArrayBuffer.empty[String]
			syncStepCapture.subscribeSyncCallbacks(
				restored => {
					syncOrder += "directSubscriber"
					if restored ne s0 then break(s"Expected direct subscriber to see s0, got ${restored.label}")
				},
				err => break(s"Unexpected error in direct subscriber: $err")
			)
			syncFence.advance { prev =>
				syncOrder += "downstreamUpdater"
				if prev ne s0 then break(s"Expected downstream updater to see s0, got ${prev.label}")
				Task_ready(s2)
			}.subscribeSyncCallbacks(
				committed => {
					syncOrder += "downstreamSubscriber"
					if committed ne s2 then break(s"Expected downstream subscriber to see s2, got ${committed.label}")
				},
				err => break(s"Unexpected error in downstream advance: $err")
			)

			syncRollbackAccessor.rollback(
				isWithinDoSerEx = true,
				new CompletionObserver[StateBox] {
					override def onSuccess(state: StateBox, originId: OriginId): Unit = {
						syncOrder += "rollbackObserver"
						if originId != ROLLBACK_APPLIED then break(s"Expected ROLLBACK_APPLIED, got $originId")
						else if state ne s0 then break(s"Expected rollback observer state s0, got ${state.label}")
						else if syncRollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be false after synchronous downstream advance")
						else if !syncFence.committedState.is(s2) then break(s"Expected syncFence.committedState to be s2, got ${syncFence.committedState}")
					}

					override def onError(e: Throwable, originId: OriginId): Unit = break(s"Unexpected error in rollback observer: $e")
				}
			)

			val expectedOrder = Seq("directSubscriber", "downstreamUpdater", "downstreamSubscriber", "rollbackObserver")
			if syncOrder.toSeq != expectedOrder then break(s"Unexpected Option B dispatch order: expected $expectedOrder, got ${syncOrder.toSeq}")
			else {
				// Part 2: Asynchronous downstream advance queued behind the rolled-back step starts before rollbackObserver runs,
				// leaving committed == stepCapture while isEmpty == false; isSettledAtFenceTail must still return false.
				val asyncFence = CausalFence[StateBox, doer.type](doer)(s0)
				val asyncSpeculativeStep = Captor[StateBox]()
				val downstreamAsyncStep = Captor[StateBox]()
				var asyncRollbackAccessor: asyncFence.RollbackAccessor[StateBox] = null
				asyncFence.advanceSpeculatively { (_, rba) =>
					asyncRollbackAccessor = rba
					asyncSpeculativeStep
				}

				var downstreamAsyncStarted = false
				asyncFence.advance { prev =>
					downstreamAsyncStarted = true
					if prev ne s0 then break(s"Expected async downstream updater to see s0, got ${prev.label}")
					downstreamAsyncStep
				}

				var asyncRollbackObserved = false
				asyncRollbackAccessor.rollback(
					isWithinDoSerEx = true,
					new CompletionObserver[StateBox] {
						override def onSuccess(state: StateBox, originId: OriginId): Unit = {
							asyncRollbackObserved = true
							if originId != ROLLBACK_APPLIED then break(s"Expected ROLLBACK_APPLIED, got $originId")
							else if state ne s0 then break(s"Expected restored state s0, got ${state.label}")
							else if !downstreamAsyncStarted then break("Expected async downstream updater to have started before rollbackObserver ran")
							else if asyncFence.committed ne asyncRollbackAccessor.stepCapture then break("Expected asyncFence.committed to still equal stepCapture while downstream async step is pending")
							else if asyncFence.isEmpty then break("Expected asyncFence.isEmpty to be false while downstream async step is pending")
							else if asyncRollbackAccessor.isSettledAtFenceTail then break("Expected isSettledAtFenceTail to be false when an async downstream step has already started")
						}

						override def onError(e: Throwable, originId: OriginId): Unit = break(s"Unexpected error in async rollback observer: $e")
					}
				)

				if !asyncRollbackObserved then break("Expected async rollback observer to execute synchronously")
				else promise.trySuccess(())
			}
		}
		gate
	}
}
