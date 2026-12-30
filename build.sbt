
ThisBuild / version := "0.1.1-SNAPSHOT"

ThisBuild / scalaVersion := "3.8.4"

ThisBuild / javacOptions ++= Seq("--release", "21")

ThisBuild / libraryDependencies ++= Seq(
	// "readren" %% "sequencer-core" % "0.3.0-SNAPSHOT",

	"com.outr" %% "scribe" % "3.19.0",
	"com.outr" %% "scribe-file" % "3.19.0",

	"org.typelevel" %% "scalacheck-effect" % "2.1.0" % Test,
	"org.typelevel" %% "scalacheck-effect-munit" % "2.1.0" % Test,
	"org.typelevel" %% "weaver-cats" % "0.13.0" % Test,
	"org.typelevel" %% "weaver-scalacheck" % "0.13.0" % Test
)

ThisBuild / scalacOptions ++= Seq(
	"-preview",
//	"-source:future",
//	"-language:strictEquality",
	"-experimental",
//	"-deprecation",
	"-feature",
	"-explain",
	// "-Xprint-suspension" // Usefull to discover macro dependency issues like ciclic dependencies.
	//	"-Xcheck-macros",			// This flag enables extra runtime checks that try to find ill-formed trees or types as soon as they are created.
	// "-Yexplicit-nulls"
)

// Required so SBT knows how to look for and execute your Weaver Suites
ThisBuild / testFrameworks += new TestFramework("weaver.framework.CatsEffect")

// These two lines are required for the "-ea" VM option to work when running with SBT. Note that this does not affect IntelliJ's run configurations. Use add "-ea" to the run-configurations' VM options to achieve the same.
ThisBuild / fork := true
ThisBuild / javaOptions ++= Seq("-ea")

ThisBuild / run / connectInput := true // tells sbt to connect the console's input to the executed method in Test.

// Avoids the key not used warning for `idePackagePrefix`.
Global / excludeLintKeys += idePackagePrefix

// registers the test framework
ThisBuild / testFrameworks += new TestFramework("munit.Framework")

lazy val common = (project in file("common"))
	.settings(
		name := "common",
		idePackagePrefix := Some("readren.common"),
		scalacOptions ++= Seq("-source:future", "-language:strictEquality")
	)

lazy val sequencerCore = (project in file("sequencer/core"))
	.dependsOn(common)
	.settings(
		name := "sequencer_core",
		idePackagePrefix := Some("readren.sequencer"),
		scalacOptions ++= Seq("-language:strictEquality")
	)

lazy val sequencerProviders = (project in file("sequencer/providers"))
	.dependsOn(sequencerCore % "compile->compile;test->test")
	.settings(
		name := "sequencer_providers",
		idePackagePrefix := Some("readren.sequencer"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val sequencerProvidersManager = (project in file("sequencer/providers-manager"))
	.dependsOn(sequencerProviders)
	.settings(
		name := "sequencer_providers-manager",
		idePackagePrefix := Some("readren.sequencer"),
		scalacOptions ++= Seq("-source:future")
	)

val AkkaVersion = "2.10.9"

ThisBuild / resolvers += "akka-secure-mvn" at "https://repo.akka.io/etrfSax3No5yDclhqKsWorQ2woYHeQyiMUw8j2voy0hIYsT2/secure"
ThisBuild / resolvers += Resolver.url("akka-secure-ivy", url("https://repo.akka.io/etrfSax3No5yDclhqKsWorQ2woYHeQyiMUw8j2voy0hIYsT2/secure"))(Resolver.ivyStylePatterns)

lazy val sequencerAkkaIntegration = (project in file("sequencer/akka-integration"))
	.dependsOn(sequencerCore, common)
	.settings(
		name := "sequencer_akka-integration",
		idePackagePrefix := Some("readren.sequencer.akka"),
		scalacOptions ++= Seq("-language:strictEquality", "-source:future"),
		resolvers += "Akka library repository".at("https://repo.akka.io/maven"),
		libraryDependencies ++= Seq(
			"ch.qos.logback" % "logback-classic" % "1.5.18",
			"com.typesafe.akka" %% "akka-actor-typed" % AkkaVersion,
			"com.typesafe.akka" %% "akka-actor-testkit-typed" % AkkaVersion % Test,
			"com.typesafe.akka" %% "akka-slf4j" % AkkaVersion
		)
	)

lazy val nexusCore = (project in file("nexus/core"))
	.dependsOn(sequencerCore, sequencerProviders, sequencerProvidersManager)
	.settings(
		name := "nexus_core",
		idePackagePrefix := Some("readren.nexus"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val checkedSpuron = (project in file("nexus/checked-spuron"))
	.dependsOn(nexusCore)
	.settings(
		name := "nexus_checked-spuron",
		idePackagePrefix := Some("readren.nexus"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val serialization = (project in file("serialization"))
	.dependsOn(common % "compile->compile;test->test")
	.settings(
		name := "serialization",
		idePackagePrefix := Some("readren.serialization"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val channelNio2 = (project in file("channel/nio2"))
	.dependsOn(common % "compile->compile;test->test", serialization % "compile->compile;test->test")
	.settings(
		name := "channel_nio2",
		idePackagePrefix := Some("readren.channel.nio2"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val consensusCore = (project in file("consensus/core"))
	.dependsOn(sequencerCore, sequencerProviders % Test)
	.settings(
		name := "consensus_core",
		idePackagePrefix := Some("readren.consensus"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val consensusNio2ClusterBridge = (project in file("consensus/nio2-cluster-bridge"))
	.dependsOn(common % "compile->compile;test->test", serialization % "compile->compile;test->test", channelNio2 % "compile->compile;test->test", sequencerCore, sequencerProviders, consensusCore % "compile->compile;test->test")
	.settings(
		name := "consensus_nio2-cluster-bridge",
		idePackagePrefix := Some("readren.consensus.bridge.nio2"),
		scalacOptions ++= Seq("-source:future")
	)

lazy val consensusNio2Persistence = (project in file("consensus/nio2-persistence"))
	.dependsOn(common % "compile->compile;test->test", serialization % "compile->compile;test->test", sequencerCore, sequencerProviders % Test, consensusCore % "compile->compile;test->test")
	.settings(
		name := "consensus_nio2-persistence",
		idePackagePrefix := Some("readren.consensus.persistence.nio2"),
		scalacOptions ++= Seq("-source:future")
	)

// Root project - aggregates all subprojects
lazy val root = (project in file("."))
	.aggregate(common, serialization, channelNio2, sequencerCore, sequencerProviders, sequencerAkkaIntegration, nexusCore, checkedSpuron, consensusCore, consensusNio2ClusterBridge, consensusNio2Persistence)
	.settings(
		name := "matrix",
	)

enablePlugins(DockerPlugin)

docker / dockerfile := {
	val jarFile: File = (Compile / packageBin / sbt.Keys.`package`).value
	val classpath = (Compile / managedClasspath).value
	val mainclass = (Compile / packageBin / mainClass).value.getOrElse(sys.error("Expected exactly one main class"))
	val jarTarget = s"/app/${jarFile.getName}"
	// Make a colon separated classpath with the JAR file
	val classpathString = classpath.files.map("/app/" + _.getName).mkString(":") + ":" + jarTarget
	new Dockerfile {
		// Base image
		from("amazoncorretto:21-alpine")
		// Add all files on the classpath
		copy(classpath.files, "/app/")
		// Add the JAR file
		copy(jarFile, jarTarget)
		// On launch run Java with the classpath and the main class
		entryPoint("java", "-cp", classpathString, mainclass)
		expose(5000, 5001, 5002) // Expose ports
	}
}
