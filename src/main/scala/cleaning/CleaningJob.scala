package cleaning

import org.apache.spark.sql.{SparkSession, DataFrame}

object CleaningJob {


  val inputPath  = "data/raw/Measurement_summary.csv"
  val outputPath = "data/cleaned/Measurement_summary_cleaned.csv"

  def run(spark: SparkSession): Unit = {

   
    val df: DataFrame = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)


 
    val cleanedDF: DataFrame = df.drop("Address", "PM10", "Station code")




    cleanedDF.coalesce(1).write.option("header", "true").mode("overwrite").csv(outputPath)


    println(s"Cleaned data saved to: $outputPath")


  }
}
