import org.apache.spark.sql.SparkSession

object LireCSV {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("LireCSV")
      .master("local[*]")
      .getOrCreate()

    val df = spark.read
      .format("csv")
      .option("header", "true")
      .option("inferSchema", "true")
      .load("")

    df.show(5)
    df.printSchema()

    spark.stop()
  }
}
