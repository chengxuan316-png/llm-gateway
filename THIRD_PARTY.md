# Third-party materials and release boundaries

The [runtime inventory](DEPENDENCIES.md) records Maven license metadata for libraries in the locally built Spring Boot archive. The source package excludes that archive, the local usage journal, database contents, service logs and container images. Review applicable notices before shipping binaries. No project-wide redistribution license is granted here.

- The [Maven wrapper](mvnw) carries its Apache license header. Keep the wrapper notices. The [build file](pom.xml) identifies the build, test and runtime dependencies.
- MySQL Connector/J declares GPLv2 with the Universal FOSS Exception 1.0 in its published POM. Review the [exception](https://oss.oracle.com/licenses/universal-foss-exception/) and the connector's own LICENSE before distributing an application containing the driver. Do not assume the exception covers every distribution.
- The [Compose stack](docker-compose.yml) fetches images separately. MySQL, Redis, Kafka, Grafana, Prometheus, Tempo and Nginx each have their own distribution terms. Check the exact versions and preserve applicable notices before sharing images.
- The benchmark charts and dashboard screenshot show aggregate mock workloads. No provider bills or per-request logs are included. Keep the mock data separate from live provider measurements.
- Real model APIs require an account with each provider. Review their terms, data handling and usage limits before sending customer content.
