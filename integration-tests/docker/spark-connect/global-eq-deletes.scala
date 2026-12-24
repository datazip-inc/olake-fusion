/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Modified by Datazip Inc. in 2026
 */

// Adds one global equality delete to a table partitioned by identity(<column>), as a writer does
// after partition evolution. OLake writes only partition-scoped equality deletes.
//
// Iceberg applies an equality delete to every partition when its spec is unpartitioned. The table
// only has its partitioned spec, so the partition field is dropped (a new, unpartitioned spec), the
// delete is committed under that spec, and the field is added back. Existing files are untouched.
//
// Run with spark-shell -i, configured by:
//   spark.it.table             catalog.namespace.table
//   spark.it.ids               comma-separated values of the id column to delete
//   spark.it.partition-column  the identity partition column (default region)
// Exits 0 when the delete is committed, 1 on any error.

import java.util.UUID
import org.apache.iceberg.FileFormat
import org.apache.iceberg.data.{GenericAppenderFactory, GenericRecord}
import org.apache.iceberg.encryption.EncryptedFiles
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.spark.Spark3Util

try {
  val table = Spark3Util.loadIcebergTable(spark, spark.conf.get("spark.it.table"))
  val ids = spark.conf.get("spark.it.ids").split(",").map(_.trim.toLong)
  val column = spark.conf.get("spark.it.partition-column", "region")

  val sourceId = table.schema().findField(column).fieldId()
  val field = table.spec().fields().toArray(Array.empty[org.apache.iceberg.PartitionField])
    .find(_.sourceId() == sourceId)
    .getOrElse(throw new IllegalStateException(s"$table is not partitioned by $column"))
  require(field.transform().isIdentity, s"partition field $field is not identity($column)")
  require(table.spec().fields().size() == 1, s"$table has more partition fields than $column")

  table.updateSpec().removeField(field.name()).commit()
  val spec = table.spec()
  require(spec.isUnpartitioned, s"spec $spec of $table is still partitioned")

  val deleteSchema = table.schema().select("id")
  val out = table.io().newOutputFile(
    table.locationProvider().newDataLocation(s"global-eq-delete-${UUID.randomUUID()}.parquet"))
  val writer = new GenericAppenderFactory(
      table.schema(), spec, Array(table.schema().findField("id").fieldId()), deleteSchema, null)
    .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(out), FileFormat.PARQUET, null)
  try {
    ids.foreach { id =>
      val record = GenericRecord.create(deleteSchema)
      record.setField("id", id)
      writer.write(record)
    }
  } finally {
    writer.close()
  }
  table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()

  table.updateSpec().addField(field.name(), Expressions.ref(column)).commit()
  println(s"global equality delete of ids ${ids.mkString(",")} committed to $table under spec ${spec.specId()}")
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
System.exit(0)
