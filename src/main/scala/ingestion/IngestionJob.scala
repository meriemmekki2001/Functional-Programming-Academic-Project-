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
    pw.println()

    
    pw.println("Columns and datatypes:")
    df.dtypes.foreach { case (name, dtype) =>
      pw.println(s"$name: $dtype")
    }
    pw.println("\nPreview of first 5 rows:")

    
    val rows = df.take(5)

    
    val headers = df.columns
    val colWidths = headers.map(_.length)

    
    val widths = headers.zipWithIndex.map { case (col, idx) =>
      val maxRowLen = rows.map(row => Option(row(idx)).getOrElse("null").toString.length).max
      math.max(col.length, maxRowLen)
    }

    
    def formatRow(row: Seq[Any]): String = {
      row.zip(widths).map { case (v, w) =>
        val str = Option(v).getOrElse("null").toString
        str.padTo(w, ' ')
      }.mkString(" | ")
    }

  
    pw.println(formatRow(headers))
    pw.println(widths.map("-" * _).mkString("-+-"))

    
    rows.foreach { row =>
      pw.println(formatRow(row.toSeq))
    }

    pw.close()
    println(s"Preview saved to: $previewFile")
  }
}
