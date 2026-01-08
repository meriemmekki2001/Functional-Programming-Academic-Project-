package ingestion

import org.apache.spark.sql.{SparkSession, DataFrame}

object IngestionJob {

  def run(spark: SparkSession): Unit = {

    val inputPath = "data/raw/Measurement_summary.csv"

    val df: DataFrame = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)

    println(s"Ingestion successful!")
    println(s" Number of rows ingested: ${df.count()}")

    df.show(5, truncate = false)
  }
}
