# Overview

The `@VULCAN_MODULE_NAME@` module provides [Avro](https://avro.apache.org) support for [FS2 Kafka](https://typelevel.org/fs2-kafka) using [Vulcan](https://typelevel.org/vulcan). Schemas are stored in a schema registry implementing the [Confluent Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html), like [Confluent Schema Registry](https://github.com/confluentinc/schema-registry) and [Karapace](https://github.com/Aiven-Open/karapace), using [http4s-schema-registry](https://github.com/http4s/http4s-schema-registry). Records use the same wire format as the Confluent serializers.

Documentation is kept up-to-date, currently documenting v@VERSION@ on Scala @SCALA_DOCS_VERSION@.

## Getting Started

To get started with [sbt](https://scala-sbt.org), add the following line to your `build.sbt` file.

```scala
libraryDependencies += "@ORGANIZATION@" %% "@VULCAN_MODULE_NAME@" % "@VERSION@"
```

Published for Scala @SCALA_PUBLISH_VERSIONS@.

For changes between versions, please refer to the [release notes](https://github.com/typelevel/fs2-kafka-vulcan/releases).

To upgrade from 4.x, refer to the [migration guide](migration.md).

For checking whether codecs are compatible with a schema registry in tests, there is a [MUnit testkit](testing.md#munit-testkit).

### Signatures

Stable release artifacts are signed with the [`14CA 4AC4 FDB0 0D5F`](https://keys.openpgp.org/search?q=598648A65DF64506) key.

### Compatibility

Backwards binary-compatibility for the library is guaranteed between minor and patch versions.

Version `@MAJOR_VERSION@.a.b` is backwards binary-compatible with `@MAJOR_VERSION@.c.d` for any `a.b > c.d`.

Note binary-compatibility is not guaranteed between milestone releases.

### Snapshot Releases

To use the latest snapshot release, add the following lines to your `build.sbt` file.

```scala
resolvers += Resolver.sonatypeCentralSnapshots

libraryDependencies += "@ORGANIZATION@" %% "@VULCAN_MODULE_NAME@" % "@SNAPSHOT_VERSION@"
```

## Dependencies

Refer to the table below for dependencies and version support across modules.

| Module                                                           | Dependencies                                                                                                                                                                                                                                         | Scala                                             |
| ---------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `@VULCAN_MODULE_NAME@`                                           | [fs2-kafka @FS2_KAFKA_VERSION@](https://github.com/typelevel/fs2-kafka), [http4s-schema-registry @HTTP4S_SCHEMA_REGISTRY_VERSION@](https://github.com/http4s/http4s-schema-registry), [vulcan @VULCAN_VERSION@](https://github.com/typelevel/vulcan) | Scala @VULCAN_CROSS_SCALA_VERSIONS@               |
| [`@VULCAN_TESTKIT_MUNIT_MODULE_NAME@`](testing.md#munit-testkit) | `@VULCAN_MODULE_NAME@`, [munit @MUNIT_VERSION@](https://github.com/scalameta/munit)                                                                                                                                                                  | Scala @VULCAN_TESTKIT_MUNIT_CROSS_SCALA_VERSIONS@ |

## Participation

Everyone is expected to follow the [Typelevel Code of Conduct](https://typelevel.org/code-of-conduct/) as described [here](https://github.com/typelevel/.github/blob/main/CODE_OF_CONDUCT.md).

## License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0.html). Refer to the [license file](https://github.com/typelevel/fs2-kafka-vulcan/blob/main/license.txt).
