/**
 * Copyright (c) 2013-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd., under the terms of the Snowplow
 * Limited Use License Agreement, Version 1.1 located at
 * https://docs.snowplow.io/limited-use-license-1.1 BY INSTALLING, DOWNLOADING, ACCESSING, USING OR
 * DISTRIBUTING ANY PORTION OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
import sbt._

object Dependencies {

  object V {
    // Snowplow libraries
    val streams    = "0.29.0"
    val igluClient = "4.2.1"

    // Scala and FP core
    val decline    = "2.4.1"
    val circe      = "0.14.6"
    val circeExtra = "0.14.4"
    val doobie     = "1.0.0-RC4"

    // Google Cloud
    val bigquery        = "2.77.0"
    val bigqueryStorage = "3.39.0"

    // Cloud SDKs for the Kafka and Kinesis apps
    val azureSdk = "1.18.7"
    val awsSdk2  = "2.54.18"

    // Logging
    val slf4j = "2.0.17"

    // Versions held above what something upstream asks for, to keep a vulnerable copy out of the
    // images. See the *SecurityOverrides Seqs below for where each one applies.
    val netty      = "4.1.138.Final"
    val jackson    = "2.22.4"
    val guava      = "33.7.2-jre"
    val snappyJava = "1.1.10.9"

    // Test only
    val catsEffect       = "3.5.4"
    val specs2           = "4.20.0"
    val catsEffectSpecs2 = "1.5.0"

    // Compiler plugins
    val betterMonadicFor = "0.3.1"
  }

  // Snowplow libraries
  val streamsCore      = "com.snowplowanalytics" %% "streams-core"             % V.streams
  val kinesis          = "com.snowplowanalytics" %% "kinesis"                  % V.streams
  val pubsub           = "com.snowplowanalytics" %% "pubsub"                   % V.streams
  val loaders          = "com.snowplowanalytics" %% "loaders-common"           % V.streams
  val runtime          = "com.snowplowanalytics" %% "runtime-common"           % V.streams
  val igluClientHttp4s = "com.snowplowanalytics" %% "iglu-scala-client-http4s" % V.igluClient
  // org.lz4:lz4-java is superseded by at.yawk.lz4:lz4-java, which the kafka module brings in
  val kafka = "com.snowplowanalytics" %% "kafka" % V.streams exclude ("org.lz4", "lz4-java")

  // Scala and FP core
  val decline           = "com.monovore" %% "decline-effect"       % V.decline
  val circeGenericExtra = "io.circe"     %% "circe-generic-extras" % V.circeExtra
  val circeLiteral      = "io.circe"     %% "circe-literal"        % V.circe
  val doobie            = "org.tpolecat" %% "doobie-core"          % V.doobie

  // Google Cloud
  val bigquery        = "com.google.cloud" % "google-cloud-bigquery"        % V.bigquery
  val bigqueryStorage = "com.google.cloud" % "google-cloud-bigquerystorage" % V.bigqueryStorage

  // Cloud SDKs for the Kafka and Kinesis apps
  val azureIdentity = "com.azure"              % "azure-identity" % V.azureSdk
  val stsSdk2       = "software.amazon.awssdk" % "sts"            % V.awsSdk2

  // Logging
  val slf4j      = "org.slf4j" % "slf4j-simple" % V.slf4j
  val julToSlf4j = "org.slf4j" % "jul-to-slf4j" % V.slf4j

  // Artifacts named only to force a version up; grouped into the *SecurityOverrides Seqs below
  val nettyCommon     = "io.netty"                   % "netty-common"     % V.netty
  val jacksonDatabind = "com.fasterxml.jackson.core" % "jackson-databind" % V.jackson
  val guava           = "com.google.guava"           % "guava"            % V.guava
  val snappyJava      = "org.xerial.snappy"          % "snappy-java"      % V.snappyJava
  private val kafkaNettyModules = Seq(
    "netty-codec-http2",
    "netty-handler-proxy",
    "netty-resolver-dns-native-macos",
    "netty-transport-native-epoll",
    "netty-transport-native-kqueue"
  ).map("io.netty" % _ % V.netty)

  // Test only
  val specs2            = "org.specs2"    %% "specs2-core"                % V.specs2           % Test
  val catsEffectSpecs2  = "org.typelevel" %% "cats-effect-testing-specs2" % V.catsEffectSpecs2 % Test
  val catsEffectTestkit = "org.typelevel" %% "cats-effect-testkit"        % V.catsEffect       % Test

  // Compiler plugins
  val betterMonadicFor = "com.olegpy" %% "better-monadic-for" % V.betterMonadicFor

  // Security overrides, grouped by the module they apply to. An entry is needed only while it still
  // evicts something: once the upstream catches up, delete it. To check, drop the line and compare
  // the resolved runtime classpath before and after; reading the dependency tree for eviction
  // markers is unreliable, because sbt truncates long lines.

  // Applies to core, and so to the app modules, which depend on it.
  val coreSecurityOverrides = Seq(jacksonDatabind, guava)

  // azure-identity, which the kafka module brings in, brings an older Netty via azure-core-http-netty
  // and reactor-netty-http. Naming these modules pulls the rest of the Netty family up alongside
  // them. The three native modules also put their unclassified jar on the classpath.
  val kafkaSecurityOverrides = Seq(snappyJava) ++ kafkaNettyModules

  // google-cloud-bigquery, via core, brings an older netty-common.
  val pubsubSecurityOverrides = Seq(nettyCommon)

  val coreDependencies = Seq(
    streamsCore,
    loaders,
    runtime,
    igluClientHttp4s,
    bigqueryStorage,
    bigquery,
    decline,
    doobie,
    circeGenericExtra,
    specs2,
    catsEffectSpecs2,
    catsEffectTestkit,
    circeLiteral % Test,
    julToSlf4j,
    slf4j % Runtime
  ) ++ coreSecurityOverrides

  val kafkaDependencies = Seq(
    kafka,
    slf4j      % Runtime,
    julToSlf4j % Runtime,
    azureIdentity,
    specs2,
    catsEffectSpecs2
  ) ++ kafkaSecurityOverrides

  val pubsubDependencies = Seq(
    pubsub,
    slf4j      % Runtime,
    julToSlf4j % Runtime,
    specs2,
    catsEffectSpecs2
  ) ++ pubsubSecurityOverrides

  val kinesisDependencies = Seq(
    kinesis,
    slf4j      % Runtime,
    julToSlf4j % Runtime,
    stsSdk2    % Runtime,
    specs2,
    catsEffectSpecs2
  )

}
