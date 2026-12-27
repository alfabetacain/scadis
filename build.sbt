import org.typelevel.scalacoptions.ScalacOption
import org.typelevel.sbt.tpolecat.DevMode
import org.typelevel.scalacoptions.ScalacOptions

val scala3 = "3.3.9"
ThisBuild / scalaVersion               := scala3
ThisBuild / version                    := "0.1.0-SNAPSHOT"
ThisBuild / organization               := "dk.alfabetacain"
ThisBuild / organizationName           := "alfabetacain"
ThisBuild / tpolecatDefaultOptionsMode := DevMode

lazy val fs2Version    = "3.16.0"
lazy val catsEffect    = "3.7.1"
lazy val logback       = "1.6.10"
lazy val log4cats      = "2.8.0"
lazy val munit         = "1.3.7"
lazy val catsParse     = "1.1.0"

lazy val commonSettings = Seq(
  crossScalaVersions := Seq(scala3),
  Compile / run / fork := true,
  Test / fork          := true,
  tpolecatScalacOptions += ScalacOptions.other("-no-indent"),
)

lazy val core = (project in file("core"))
  .settings(commonSettings)
  .settings(
    name := "scadis-core",
    libraryDependencies ++= Seq(
      "org.scodec"        %% "scodec-core"        % "2.3.3",
      "org.typelevel"     %% "cats-parse"         % catsParse,
      "co.fs2"            %% "fs2-core"           % fs2Version,
      "co.fs2"            %% "fs2-scodec"         % fs2Version,
      "co.fs2"            %% "fs2-io"             % fs2Version,
      "org.typelevel"     %% "cats-effect-kernel" % catsEffect,
      "org.typelevel"     %% "log4cats-core"      % log4cats,
      "org.typelevel"     %% "log4cats-slf4j"     % log4cats   % Test,
      "ch.qos.logback"     % "logback-classic"    % logback    % Test,
      "org.typelevel"     %% "cats-effect"        % catsEffect % Test,
      "org.testcontainers" % "testcontainers"     % "2.0.5"    % Test,
      "org.testcontainers" % "testcontainers-toxiproxy" % "2.0.5" % Test,
      "org.scalameta"     %% "munit"              % munit      % Test,
      "org.scalameta"     %% "munit-scalacheck"   % "1.3.1"    % Test,
      "org.typelevel"     %% "munit-cats-effect"  % "2.2.1"    % Test,
      "org.typelevel" %% "scalacheck-effect-munit" % "2.1.0" % Test,
      "org.typelevel" %% "cats-effect-testkit"  % catsEffect  % Test,
    ),
  )

lazy val repl = (project in file("repl"))
  .settings(commonSettings)
  .settings(
    name := "scadis-repl",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect"     % catsEffect,
      "org.typelevel" %% "log4cats-slf4j"  % log4cats,
      "ch.qos.logback" % "logback-classic" % logback,
    ),
  ).dependsOn(core)

lazy val benchmarks = (project in file("benchmarks"))
  .settings(commonSettings)
  .settings(
    name := "scadis-benchmarks",
    fork := true,
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect"        % catsEffect,
      "org.typelevel" %% "log4cats-slf4j"     % log4cats,
      "ch.qos.logback" % "logback-classic"    % logback,
      "org.testcontainers" % "testcontainers" % "2.0.5",
    ),
  )
  .enablePlugins(JmhPlugin)
  .dependsOn(core)

lazy val root = (project in file("."))
  .aggregate(core, repl, benchmarks)
  .settings(
    name               := "scadis",
    crossScalaVersions := Nil,
    publish / skip     := true,
  )
