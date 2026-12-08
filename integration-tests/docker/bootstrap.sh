#!/bin/sh
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by Datazip Inc. in 2026

# Serial bootstrap, once per stack: optimizer group, optimizer, catalogs. All through the
# public REST API, exactly as a user sets Fusion up. Run by the fusion-init service.
#
#   API                    REST base URL, e.g. http://fusion:1630/api/ams/v1
#   OPTIMIZER_PARALLELISM  optimizer parallelism to scale out
#   SKIP_HIVE_CATALOG      true: do not create olake_hive (the core stack has no metastore)
#   S3_WAREHOUSE           set: olake_iceberg stores its tables on AWS S3 at this location,
#                          with AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and
#                          AWS_SESSION_TOKEN (the performance workflow's OIDC credentials),
#                          instead of on MinIO

set -e
H='X-Request-Source: Web'

echo "Waiting for Fusion at $API..."
i=0
until curl -sf "$API/versionInfo" >/dev/null 2>&1; do
  i=$((i+1)); [ $i -gt 300 ] && { echo "Fusion did not come up"; exit 1; }
  sleep 2
done

curl -sf -c /tmp/c -X POST "$API/login" -H "$H" -H 'Content-Type: application/json' \
  -d '{"user":"admin","password":"password"}'
echo

echo "Creating optimizer group spark-container"
curl -sf -b /tmp/c -X POST "$API/optimize/resourceGroups" -H "$H" -H 'Content-Type: application/json' \
  -d '{"name":"spark-container","container":"sparkContainer","properties":{}}'
echo

echo "Scaling out Spark optimizer, parallelism=$OPTIMIZER_PARALLELISM"
curl -sf -b /tmp/c -X POST "$API/optimize/optimizerGroups/spark-container/optimizers" -H "$H" \
  -H 'Content-Type: application/json' -d "{\"parallelism\":$OPTIMIZER_PARALLELISM}"
echo

if [ -n "${S3_WAREHOUSE:-}" ]; then
  # Iceberg's S3FileIO reads the s3.* keys, session token included; Fusion hands the catalog
  # properties to the optimizer, so it reaches S3 with the same credentials.
  echo "Creating catalog olake_iceberg on $S3_WAREHOUSE"
  curl -sf -b /tmp/c -X POST "$API/catalogs" -H "$H" -H 'Content-Type: application/json' -d '{
      "name":"olake_iceberg",
      "type":"custom",
      "optimizerGroup":"spark-container",
      "tableFormatList":["ICEBERG"],
      "storageConfig":{
        "storage.type":"S3",
        "storage.s3.region":"'"$AWS_REGION"'"
      },
      "authConfig":{
        "auth.type":"custom"
      },
      "properties":{
        "catalog-impl":"org.apache.iceberg.jdbc.JdbcCatalog",
        "uri":"jdbc:postgresql://10.210.40.20:5432/iceberg",
        "jdbc.user":"iceberg",
        "jdbc.password":"password",
        "jdbc.driver":"org.postgresql.Driver",
        "jdbc.schema-version":"V1",
        "warehouse":"'"$S3_WAREHOUSE"'",
        "io-impl":"org.apache.iceberg.aws.s3.S3FileIO",
        "client.region":"'"$AWS_REGION"'",
        "s3.access-key-id":"'"$AWS_ACCESS_KEY_ID"'",
        "s3.secret-access-key":"'"$AWS_SECRET_ACCESS_KEY"'",
        "s3.session-token":"'"$AWS_SESSION_TOKEN"'",
        "cache-enabled":"false"
      },
      "tableProperties":{}
    }'
  echo
  echo "Fusion initialised (olake_iceberg on S3, no Hive catalog)."
  exit 0
fi

echo "Creating catalog olake_iceberg"
curl -sf -b /tmp/c -X POST "$API/catalogs" -H "$H" -H 'Content-Type: application/json' -d '{
    "name":"olake_iceberg",
    "type":"custom",
    "optimizerGroup":"spark-container",
    "tableFormatList":["ICEBERG"],
    "storageConfig":{
      "storage.type":"S3",
      "storage.s3.endpoint":"http://10.210.40.5:9000",
      "storage.s3.region":"us-east-1"
    },
    "authConfig":{
      "auth.type":"AKSK",
      "auth.aksk.access-key":"admin",
      "auth.aksk.secret-key":"password"
    },
    "properties":{
      "catalog-impl":"org.apache.iceberg.jdbc.JdbcCatalog",
      "uri":"jdbc:postgresql://10.210.40.20:5432/iceberg",
      "jdbc.user":"iceberg",
      "jdbc.password":"password",
      "jdbc.driver":"org.postgresql.Driver",
      "jdbc.schema-version":"V1",
      "warehouse":"s3://warehouse/olake_iceberg/",
      "s3.path-style-access":"true",
      "io-impl":"org.apache.iceberg.aws.s3.S3FileIO",
      "endpoint":"http://10.210.40.5:9000",
      "access-key-id":"admin",
      "secret-access-key":"password",
      "cache-enabled":"false"
    },
    "tableProperties":{}
  }'
echo

if [ "${SKIP_HIVE_CATALOG:-false}" = "true" ]; then
  echo "Fusion initialised (no Hive catalog)."
  exit 0
fi

# A Hive catalog, as OLake-UI creates one (uri, warehouse, clients, S3 storage, AK/SK), plus
# s3.path-style-access, which MinIO needs and OLake-UI's Hive mapping does not set.
echo "Creating catalog olake_hive"
curl -sf -b /tmp/c -X POST "$API/catalogs" -H "$H" -H 'Content-Type: application/json' -d '{
    "name":"olake_hive",
    "type":"hive",
    "optimizerGroup":"spark-container",
    "tableFormatList":["ICEBERG"],
    "storageConfig":{
      "storage.type":"S3",
      "storage.s3.endpoint":"http://10.210.40.5:9000",
      "storage.s3.region":"us-east-1"
    },
    "authConfig":{
      "auth.type":"AK/SK",
      "auth.ak_sk.access_key":"admin",
      "auth.ak_sk.secret_key":"password"
    },
    "properties":{
      "uri":"thrift://10.210.40.30:9083",
      "warehouse":"s3://warehouse/olake_hive/",
      "clients":"5",
      "s3.path-style-access":"true",
      "cache-enabled":"false"
    },
    "tableProperties":{}
  }'
echo
echo "Fusion initialised."
