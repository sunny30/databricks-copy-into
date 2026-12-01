package org.apache.spark.sql.hive.plan.spark.sql.connector.hudi

import org.apache.avro.Schema
import org.apache.spark.sql.avro.SchemaConverters
import org.apache.spark.sql.types.StructType

object HudiSchemaUtil {
  def structToAvro(st: StructType,
                   recordName: String = "hudi_record",
                   namespace: String = "hoodie"): Schema =
    SchemaConverters.toAvroType(st, nullable = false, recordName, namespace)

  def avroToStruct(schema: Schema): StructType =
    SchemaConverters.toSqlType(schema).dataType.asInstanceOf[StructType]
}