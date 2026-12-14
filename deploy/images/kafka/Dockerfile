# The platform's Kafka image: the stock Strimzi image plus the Streamcell plugin jar (authorizer and topic
# policies) and, for tiered storage (KIP-405, spike), Aiven's RemoteStorageManager with its Azure Blob backend.
# Not a fork: the jars use Kafka's public extension points, and run on brokers and controllers.
#
# tiered-storage-for-apache-kafka (Apache-2.0), release v1.2.1, whose CI covers Kafka 3.8 to 4.4. The archives are
# checked against the digests below (recorded when the spike was written).
ARG BASE=quay.io/strimzi/kafka:1.3.0-kafka-4.3.1

FROM alpine:3.22 AS tiered
ARG TS_VERSION=1.2.1
ARG TS_CORE_SHA256=8dab47726d459b9764796eca4952cfab79b1784ede93265911e423b83c11717a
ARG TS_AZURE_SHA256=b91eecacb2c3b5a0927fe56981c61f926109af5e4544811caa427d08b28dc98d
RUN apk add --no-cache curl tar && mkdir -p /out/core /out/azure && cd /tmp \
 && for p in core azure; do \
      curl -fsSL -o $p.tgz "https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v${TS_VERSION}/$p-${TS_VERSION}.tgz"; \
    done \
 && echo "${TS_CORE_SHA256}  core.tgz" | sha256sum -c - && echo "${TS_AZURE_SHA256}  azure.tgz" | sha256sum -c - \
 && tar -xzf core.tgz -C /out/core --strip-components=1 && tar -xzf azure.tgz -C /out/azure --strip-components=1

FROM ${BASE}
COPY plugins/kafka/target/streamcell-kafka-plugins.jar /opt/kafka/libs/streamcell-kafka-plugins.jar
# a separate directory per archive, as the plugin's own image does: the class path names both
COPY --from=tiered /out /opt/kafka/tiered-storage
