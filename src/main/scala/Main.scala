import org.apache.spark.sql.SparkSession
import ingestion.IngestionJob
import org.apache.log4j.{Level, Logger}
import cleaning.CleaningJob
import features.FeatureEngineeringJob
import analytics.AnalyticsJob
// import training.TrainingJob
// import evaluation.EvaluationJob


object Main {
  def main(args: Array[String]): Unit = {

    if (args.isEmpty) {
      throw new IllegalArgumentException(
        "Please specify a phase: ingestion | cleaning | features | training | eval"
      )
    }

    val spark = SparkSession.builder()
      .appName(s"Pollution Project - ${args(0)}")
      .getOrCreate()

    args(0) match {
      case "ingestion" => IngestionJob.run(spark)
      case "cleaning"  => CleaningJob.run(spark)
      case "features"  => FeatureEngineeringJob.run(spark)
      case "analytics"  => AnalyticsJob.run(spark)
      // case "training"  => TrainingJob.run(spark)
      // case "eval"      => EvaluationJob.run(spark)
      case other =>
        throw new IllegalArgumentException(s"Unknown phase: $other")
    }

    spark.stop()
  }
}
