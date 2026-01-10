package analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object AnalyticsJob {

  val inputPath  = "data/raw/Measurement_summary.csv"
  val outputPath = "data/analytics"

  def run(spark: SparkSession): Unit = {

    // Load dataset
    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)
      .withColumnRenamed("PM2.5", "PM25")
      .withColumn("year", year(col("Measurement date")))
      .withColumn("month", month(col("Measurement date")))
      .withColumn("day", dayofmonth(col("Measurement date")))
      .withColumn("hour", hour(col("Measurement date")))

    df.cache()

    // ===============================
    //  Station-level exposure per year
    // ===============================
    val stationStats = df.groupBy("year", "Station code")
      .agg(
        avg("PM25").alias("avg_PM25"),
        avg("PM10").alias("avg_PM10"),
        avg("NO2").alias("avg_NO2"),
        avg("SO2").alias("avg_SO2"),
        avg("CO").alias("avg_CO"),
        max("PM25").alias("max_PM25"),
        max("PM10").alias("max_PM10")
      )

    stationStats.write
      .option("header", "true")
      .mode("overwrite")
      .csv(s"$outputPath/station_stats")

    // ===============================
    // Hourly trends (PER YEAR)
    // ===============================
    val hourlyStats = df.groupBy("year", "hour")
      .agg(
        avg("PM25").alias("avg_PM25"),
        avg("PM10").alias("avg_PM10"),
        avg("NO2").alias("avg_NO2")
      )
      .orderBy("year", "hour")

    hourlyStats.write
      .option("header", "true")
      .mode("overwrite")
      .csv(s"$outputPath/hourly_trends")

    // ===============================
    // Monthly / seasonal trends
    // ===============================
    val monthlyStats = df.groupBy("year", "month")
      .agg(
        avg("PM25").alias("avg_PM25"),
        avg("PM10").alias("avg_PM10"),
        avg("NO2").alias("avg_NO2")
      )
      .orderBy("year", "month")

    monthlyStats.write
      .option("header", "true")
      .mode("overwrite")
      .csv(s"$outputPath/monthly_trends")

    // ===============================
    //  Critical pollution periods
    // ===============================
    val critical = df.filter(
      col("PM25") > 25 ||
      col("PM10") > 50 ||
      col("NO2") > 200
    )

    val criticalStats = critical.groupBy("year", "Station code")
      .agg(count("*").alias("critical_hours"))
      .orderBy(desc("critical_hours"))

    criticalStats.write
      .option("header", "true")
      .mode("overwrite")
      .csv(s"$outputPath/critical_periods")

    // ===============================
    //  Correlations between pollutants
    // ===============================
    val correlationStats = df.groupBy("year")
      .agg(
        corr("PM25", "NO2").alias("corr_PM25_NO2"),
        corr("PM10", "NO2").alias("corr_PM10_NO2"),
        corr("PM25", "PM10").alias("corr_PM25_PM10")
      )

    correlationStats.write
      .option("header", "true")
      .mode("overwrite")
      .csv(s"$outputPath/correlations")

    println("Analytics job completed successfully ")
  }
}
