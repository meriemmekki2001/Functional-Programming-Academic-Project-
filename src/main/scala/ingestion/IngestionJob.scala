package ingestion

import org.apache.spark.sql.{SparkSession, DataFrame}
import java.io.{File, PrintWriter}

object IngestionJob {

  def run(spark: SparkSession): Unit = {

    val inputPath = "data/raw/Measurement_summary.csv"
    val previewFile = "outputs/ingestion_preview.txt"

    val df: DataFrame = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)

    val rowCount = df.count()


    val file = new File(previewFile)
    val pw = new PrintWriter(file)

    
    pw.println(s"Ingestion successful!")
    pw.println(s"Number of rows ingested: $rowCount")
    pw.println(s"\nPreview of first 5 rows:")

  
    val rows = df.take(5)


    val headers = df.columns.mkString(" | ")
    pw.println(headers)
    pw.println("-" * headers.length)

 
    rows.foreach { row =>
      val line = row.toSeq.map {
        case null => "null"
        case v => v.toString
      }.mkString(" | ")
      pw.println(line)
    }

    pw.close()
    println(s"Preview saved to: $previewFile")
  }
}
