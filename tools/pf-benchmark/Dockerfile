#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by Datazip Inc. in 2026
#

# Image of the benchmark program (issue #117), on the Fusion optimizer's image so the Spark arm runs
# the same Spark build (apache/spark:3.5.8, Java 17) as the Fusion optimizer (D-14).
# Build the module first:
#   ./mvnw -Pskip-dashboard-build,pf-benchmark -DskipTests clean package -pl tools/pf-benchmark
ARG FUSION_SPARK_IMAGE=olakego/fusion-spark:latest
FROM ${FUSION_SPARK_IMAGE}

USER root
COPY target/lib/ /opt/pf-benchmark/lib/
COPY target/fusion-pf-benchmark-*-SNAPSHOT.jar /opt/pf-benchmark/lib/
RUN chown -R spark:spark /opt/pf-benchmark
USER spark

# The entrypoint stays the Spark image's, which Spark's executor pods use. Benchmark pods set their
# own command (k8s/pf-benchmark.yaml); the benchmark's jars come first, so its Avro 1.12 (needed by
# Iceberg 1.7.2) wins over Spark's 1.11:
#   java -cp '/opt/pf-benchmark/lib/*:/opt/spark/jars/*' io.olake.fusion.benchmark.Main <mode>
