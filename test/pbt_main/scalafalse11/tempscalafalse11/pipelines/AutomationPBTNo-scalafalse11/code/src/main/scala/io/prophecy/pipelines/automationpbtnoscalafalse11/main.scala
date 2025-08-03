package io.prophecy.pipelines.automationpbtnoscalafalse11

import io.prophecy.libs._
import io.prophecy.pipelines.automationpbtnoscalafalse11.config._
import io.prophecy.pipelines.automationpbtnoscalafalse11.functions.UDFs._
import io.prophecy.pipelines.automationpbtnoscalafalse11.functions.PipelineInitCode._
import io.prophecy.pipelines.automationpbtnoscalafalse11.graph._
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object Main {

  def apply(context: Context): Unit = {
    val df_s3_source_dataset = s3_source_dataset(context)
    create_customer_lookup(context, df_s3_source_dataset)
    val df_reformat_customer_info =
      reformat_customer_info(context, df_s3_source_dataset)
    val df_execute_sql_query = execute_sql_query(context, df_s3_source_dataset)
    val df_execute_script    = execute_script(context,    df_reformat_customer_info)
  }

  def main(args: Array[String]): Unit = {
    val config = ConfigurationFactoryImpl.getConfig(args)
    val spark: SparkSession = SparkSession
      .builder()
      .appName("AutomationPBT-scalafalse11")
      .enableHiveSupport()
      .getOrCreate()
    val context = Context(spark, config)
    spark.conf.set("prophecy.metadata.pipeline.uri",
                   "pipelines/AutomationPBTNo-scalafalse11"
    )
    spark.conf.set("spark.default.parallelism",             "4")
    spark.conf.set("spark.sql.legacy.allowUntypedScalaUDF", "true")
    registerUDFs(spark)
    MetricsCollector.instrument(spark,
                                "pipelines/AutomationPBTNo-scalafalse11"
    ) {
      apply(context)
    }
  }

}
