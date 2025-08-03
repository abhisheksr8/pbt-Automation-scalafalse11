package io.prophecy.pipelines.automationpbtnoscalafalse11.graph

import io.prophecy.libs._
import io.prophecy.pipelines.automationpbtnoscalafalse11.functions.PipelineInitCode._
import io.prophecy.pipelines.automationpbtnoscalafalse11.functions.UDFs._
import io.prophecy.pipelines.automationpbtnoscalafalse11.config.Context
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object execute_sql_query {

  def apply(context: Context, in0: DataFrame): DataFrame = {
    in0.createOrReplaceTempView("in0")
    context.spark.sql("select * from in0")
  }

}
