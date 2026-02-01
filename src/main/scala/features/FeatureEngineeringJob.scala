package features

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._

object FeatureEngineeringJob {

  val inputPath  = "data/cleaned/cleaned.csv"
  val outputPath = "data/features"

  def run(spark: SparkSession): Unit = {


    val df: DataFrame = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)

    println("Schema before feature engineering:")
    df.printSchema()

    // =============================
    //  Time-based features
    // =============================
    val dfTime = df
      .withColumn("hour", hour(col("Measurement date")))
      .withColumn("day", dayofmonth(col("Measurement date")))
      .withColumn("weekday", dayofweek(col("Measurement date")) - 1) // 0 = Monday
      .withColumn(
        "is_weekend",
        when(col("weekday").isin(5, 6), 1).otherwise(0)
      )
      .withColumn("month", month(col("Measurement date")))
      .withColumn("day_of_year", dayofyear(col("Measurement date")))

    // =============================
    //  Cyclical encoding 
    // =============================
    val dfCyclical = dfTime
      .withColumn(
        "hour_sin",
        sin(lit(2 * Math.PI) * col("hour") / lit(24))
      )
      .withColumn(
        "hour_cos",
        cos(lit(2 * Math.PI) * col("hour") / lit(24))
      )
      .withColumn(
        "month_sin",
        sin(lit(2 * Math.PI) * col("month") / lit(12))
      )
      .withColumn(
        "month_cos",
        cos(lit(2 * Math.PI) * col("month") / lit(12))
      )
      .withColumn(
        "doy_sin",
        sin(lit(2 * Math.PI) * col("day_of_year") / lit(365))
      )
      .withColumn(
        "doy_cos",
        cos(lit(2 * Math.PI) * col("day_of_year") / lit(365))
      )

    // =============================
    //  Split data by year
    // =============================
    val df2017 = dfCyclical.filter(year(col("Measurement date")) === 2017)
    val df2018 = dfCyclical.filter(year(col("Measurement date")) === 2018)
    val df2019 = dfCyclical.filter(year(col("Measurement date")) === 2019)

    // =============================
    //  Drop unnecessary columns
    // =============================
    val final2017 = df2017.drop("hour", "month", "Measurement date","day_of_year")
    val final2018 = df2018.drop("hour", "month", "Measurement date","day_of_year")
    val final2019 = df2019.drop("hour", "month", "Measurement date","day_of_year")

    // =============================
    //  Save results
    // =============================
    final2017.coalesce(1)
      .write.mode("overwrite").option("header", "true")
      .csv(s"$outputPath/2017")

    final2018.coalesce(1)
      .write.mode("overwrite").option("header", "true")
      .csv(s"$outputPath/2018")

    final2019.coalesce(1)
      .write.mode("overwrite").option("header", "true")
      .csv(s"$outputPath/2019")

    println("Feature engineering completed successfully.")
  }
}
