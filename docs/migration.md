# Migration Guide

fs2-kafka-vulcan 5.x uses [Vulcan](https://typelevel.org/vulcan) 2.x, which is written in pure Scala, without the official Apache Avro Java library. Serializers and deserializers are now part of fs2-kafka-vulcan, instead of using the Confluent serializers, and schema registries are accessed using [http4s-schema-registry](https://github.com/http4s/http4s-schema-registry).

This page describes what has changed from 4.x, and what to use instead in 5.x. Records use the same wire format as in 4.x, and `Codec` schemas remain the same, except in some [minor cases](https://typelevel.org/vulcan/migration.html#behaviour-changes).

## Dependencies

fs2-kafka-vulcan 5.x is published under `@ORGANIZATION@` instead of `com.github.fd4s`, and no longer depends on the Apache Avro or Confluent libraries, so the Confluent resolver is no longer needed.

```scala
libraryDependencies += "@ORGANIZATION@" %% "@VULCAN_MODULE_NAME@" % "@VERSION@"
```

The `@VULCAN_TESTKIT_MUNIT_MODULE_NAME@` module keeps its name. Both modules are published for Scala @SCALA_PUBLISH_VERSIONS@, and Scala 2.12 is no longer supported.

Codecs use Vulcan 2.x, which is published under `org.typelevel` and uses the `org.typelevel.vulcan` package, so if you depend on Vulcan directly, also update it. Also see the Vulcan 2.x [migration guide](https://typelevel.org/vulcan/migration.html).

The schema registry client uses an http4s `Client`, for example `http4s-ember-client`.

## API Changes

The following table shows what has changed from 4.x, and what to use instead in 5.x.

| 4.x                                                                                                              | 5.x                                                                                                                                                                    |
| ---------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `import vulcan.Codec`                                                                                            | `import org.typelevel.vulcan.Codec`                                                                                                                                    |
| `SchemaRegistryClientSettings[F](baseUrl)`                                                                       | `SchemaRegistryClientBuilder.default(client, uri)`, then `build`, with an http4s `Client` and `Uri`                                                                    |
| `withAuth(auth)`, with `fs2.kafka.vulcan.Auth`                                                                   | `withAuth(auth)`, with `org.http4s.schemaregistry.Auth`, which has the same `Basic`, `Bearer` and `None` options                                                       |
| SSL, proxy, timeout and header properties                                                                        | Configure the http4s `Client`, for example using `EmberClientBuilder` settings and client middleware                                                                   |
| `withMaxCacheSize`                                                                                               | Removed; the client caches schemas as described in [caching](https://github.com/http4s/http4s-schema-registry#caching)                                                 |
| `AvroSettings(settings)`, `AvroSettings(client)`                                                                 | `AvroSerializer.default(client)` and `AvroDeserializer.default(client)`, with a `SchemaRegistryClient`                                                                 |
| `AvroSettings(client)` with a `MockSchemaRegistryClient`                                                         | `TestSchemaRegistry[F]`, then `client.build`, see [testing](testing.md)                                                                                                |
| `avroSerializer[A]` or `AvroSerializer[A]`, then `forKey(settings)` or `forValue(settings)`                      | `AvroSerializer.default(client)`, then `forKey[A]` or `forValue[A]`                                                                                                    |
| `avroDeserializer[A]` or `AvroDeserializer[A]`, then `forKey(settings)` or `forValue(settings)`                  | `AvroDeserializer.default(client)`, then `forKey[A]` or `forValue[A]`                                                                                                  |
| `withAutoRegisterSchemas(false)` on `AvroSettings`                                                               | `withAutoRegisterSchemas(false)` on `AvroSerializer`                                                                                                                   |
| `withKeySubjectNameStrategy`, `withValueSubjectNameStrategy` with class names                                    | `withSubjectNameStrategy(SubjectNameStrategy.RecordName)`, which applies to both keys and values; also `TopicName`, `TopicRecordName` and `SubjectNameStrategy.custom` |
| `withProperty("normalize.schemas", "true")`                                                                      | `withNormalizeSchemas(true)`                                                                                                                                           |
| `withProperty("use.latest.version", "true")`, `withProperty("use.schema.id", id)`                                | `withLatestVersion`, `withSchemaId(SchemaId(id))`; see [writer schemas](serializers.md#writer-schemas)                                                                 |
| `registerSchema[A](subject)` on `AvroSettings`, returning `F[Int]`                                               | `registerSchema[A](SubjectName(subject))` on `AvroSerializer`, returning `F[SchemaId]`                                                                                 |
| `withCreateAvroSerializer`, `withCreateAvroDeserializer`, `withRegisterSchema`, `withCreateSchemaRegistryClient` | Removed; customize requests to the schema registry using http4s client middleware                                                                                      |
| `KafkaAvroSerializer`, `KafkaAvroDeserializer`, `SchemaRegistryClient` and `CachedSchemaRegistryClient` aliases  | Removed; `org.http4s.schemaregistry.SchemaRegistryClient` replaces the Confluent client                                                                                |
| `compatibilityChecker(clientSettings)`                                                                           | `compatibilityChecker(client)`, with a `Resource[IO, SchemaRegistryClient[IO]]`                                                                                        |
| `newCompatibilityChecker(clientSettings)`, returning `IO`                                                        | `newCompatibilityChecker(client)`, with a `SchemaRegistryClient[IO]`                                                                                                   |
| `checkReaderCompatibility`, `checkWriterCompatibility`                                                           | `checkCompatibility(codec, SubjectName(subject))`                                                                                                                      |
| `assertReaderCompatibility`, `assertWriterCompatibility`                                                         | `assertCompatibility(codec, SubjectName(subject))`                                                                                                                     |

## Behaviour Changes

- Creating a serializer fails if the schema of the `Codec` is invalid, the same as for deserializers, so the producer can't be created. In 4.x, serialization failed for every record instead.
- Errors from the schema registry are `SchemaRegistryError`s, with the HTTP status, error code and message of the response. Encoding and decoding errors are Vulcan `AvroException`s, and invalid records fail with fs2-kafka `SerializationException`s and `DeserializationException`s.
- The testkit checks compatibility using the schema registry, according to the compatibility level configured for the subject. In 4.x, `assertWriterCompatibility` checked reader compatibility by mistake, so tests relying on it may now fail if schemas aren't compatible in the direction the subject requires.

## New Features

- Serializers and deserializers can share a single `SchemaRegistryClient`, including its cache, like in the [quick example](quick-example.md).
- [Schema identifiers](serializers.md#schema-identifiers) in the `__key_schema_id` and `__value_schema_id` headers, written using `withSchemaIdHeaders(true)`, like the Confluent `HeaderSchemaIdSerializer`. Deserializers read schema identifiers from headers when present.
- `registerKeySchema` and `registerValueSchema` for [registering schemas](serializers.md#registering-schemas) for the keys or values of a topic, using the subject name strategy.
