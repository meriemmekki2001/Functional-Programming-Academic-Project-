package training

import org.apache.spark.sql.SparkSession
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.feature.{VectorAssembler, StandardScaler}
import org.apache.spark.ml.regression._
import org.apache.spark.ml.evaluation.RegressionEvaluator

import java.io.{File, PrintWriter}

object TrainingJob {

  val trainPath = "data/features/2017/data.csv"
  val valPath   = "data/features/2018/data.csv"
  val testPath  = "data/features/2019/data.csv"

  val baseModelPath = "H:/Documents/Functional-Programming-Academic-Project-/models"
  val curvePath     = "data/learning_curves"
  val previewFile   = "outputs/training_preview.txt"

  def run(spark: SparkSession): Unit = {

    val pw = new PrintWriter(new File(previewFile))

    // ===============================
    // Load datasets
    // ===============================
    val trainDF = spark.read.option("header", "true").option("inferSchema", "true").csv(trainPath)
    val valDF   = spark.read.option("header", "true").option("inferSchema", "true").csv(valPath)
    val testDF  = spark.read.option("header", "true").option("inferSchema", "true").csv(testPath)

    val labelCol = "PM25"

    val featureCols = Array(
      "Latitude", "Longitude",
      "SO2", "NO2", "O3", "CO",
      "day", "weekday", "is_weekend",
      "hour_sin", "hour_cos",
      "month_sin", "month_cos",
      "doy_sin", "doy_cos"
    )

    

    // ===============================
    // Shared feature pipeline
    // ===============================
    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features_raw")

    val scaler = new StandardScaler()
      .setInputCol("features_raw")
      .setOutputCol("features")
      .setWithMean(true)
      .setWithStd(true)

    // ===============================
    // Evaluators
    // ===============================
    val rmseEval = new RegressionEvaluator()
      .setLabelCol(labelCol)
      .setPredictionCol("prediction")
      .setMetricName("rmse")

    val r2Eval = new RegressionEvaluator()
      .setLabelCol(labelCol)
      .setPredictionCol("prediction")
      .setMetricName("r2")

    // ===============================
    // Models to experiment with
    // ===============================
    val models: Seq[(String, Pipeline)] = Seq(

      // 1️ Linear Regression
      ("LinearRegression",
        new Pipeline().setStages(Array(
          assembler,
          scaler,
          new LinearRegression()
            .setLabelCol(labelCol)
            .setFeaturesCol("features")
        ))
      ),

      // 2️ Random Forest
      ("RandomForest",
        new Pipeline().setStages(Array(
          assembler,
          scaler,
          new RandomForestRegressor()
            .setLabelCol(labelCol)
            .setFeaturesCol("features")
            .setNumTrees(200)
            .setMaxDepth(10)
            .setSeed(42)
        ))
      ),

      // 3️ Gradient Boosted Trees
      ("GBT",
        new Pipeline().setStages(Array(
          assembler,
          scaler,
          new GBTRegressor()
            .setLabelCol(labelCol)
            .setFeaturesCol("features")
            .setMaxIter(100)
            .setMaxDepth(5)
            .setSeed(42)
        ))
      )
    )

    // ===============================
    // Run experiments
    // ===============================
    val fractions = Array(0.1, 0.3, 0.5, 0.7, 1.0)

    models.foreach { case (name, pipeline) =>

      pw.println(s"\n===============================")
      pw.println(s"MODEL: $name")
      pw.println(s"===============================")

      // Train full model
      val model = pipeline.fit(trainDF)

      // Validation
      val valPred = model.transform(valDF)
      pw.println(s"Validation RMSE (2018): ${rmseEval.evaluate(valPred)}")
      pw.println(s"Validation R2   (2018): ${r2Eval.evaluate(valPred)}")

      // Test
      val testPred = model.transform(testDF)
      pw.println(s"Test RMSE (2019): ${rmseEval.evaluate(testPred)}")
      pw.println(s"Test R2   (2019): ${r2Eval.evaluate(testPred)}")

      // Learning curves
      val curveResults = fractions.map { frac =>
        val sampled = trainDF.sample(false, frac, 42)
        val m = pipeline.fit(sampled)
        val p = m.transform(valDF)

        val rmse = rmseEval.evaluate(p)
        val r2   = r2Eval.evaluate(p)

        pw.println(s"Train fraction=$frac → RMSE=$rmse | R2=$r2")
        (name, frac, rmse, r2)
      }

      // Save learning curves
      val curveDF = spark.createDataFrame(curveResults)
        .toDF("model", "train_fraction", "rmse", "r2")

      curveDF
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$curvePath/$name")

      // Save model
      model.write.overwrite().save(s"$baseModelPath/$name")
    }

    pw.println("\nAll experiments completed successfully.")
    pw.close()
  }
}




// package training

// import org.apache.spark.sql.SparkSession
// import org.apache.spark.ml.{Pipeline, PipelineModel}
// import org.apache.spark.ml.feature.{VectorAssembler, StandardScaler}
// import org.apache.spark.ml.regression._
// import org.apache.spark.ml.evaluation.RegressionEvaluator

// import java.io.{File, PrintWriter}

// object TrainingJob {

//   val dataPath   = "data/features/2018/data.csv"
//   val modelPath  = "H:/Documents/Functional-Programming-Academic-Project-/models_2018_only"
//   val previewFile = "outputs/training_2018_preview.txt"

//   def run(spark: SparkSession): Unit = {

//     val pw = new PrintWriter(new File(previewFile))

//     // ===============================
//     // Load 2019 dataset
//     // ===============================
//     val dataDF = spark.read
//       .option("header", "true")
//       .option("inferSchema", "true")
//       .csv(dataPath)

//     // ===============================
//     // Train / Test split
//     // ===============================
//     val Array(trainDF, testDF) = dataDF.randomSplit(Array(0.8, 0.2), seed = 42)

//     pw.println(s"Total rows: ${dataDF.count()}")
//     pw.println(s"Train rows: ${trainDF.count()}")
//     pw.println(s"Test rows : ${testDF.count()}")

//     val labelCol = "PM25"

//     val featureCols = Array(
//       "Latitude", "Longitude",
//       "SO2", "NO2", "O3", "CO",
//       "day", "weekday", "is_weekend",
//       "hour_sin", "hour_cos",
//       "month_sin", "month_cos",
//       "doy_sin", "doy_cos"
//     )

//     // ===============================
//     // Shared feature pipeline
//     // ===============================
//     val assembler = new VectorAssembler()
//       .setInputCols(featureCols)
//       .setOutputCol("features_raw")

//     val scaler = new StandardScaler()
//       .setInputCol("features_raw")
//       .setOutputCol("features")
//       .setWithMean(true)
//       .setWithStd(true)

//     // ===============================
//     // Evaluators
//     // ===============================
//     val rmseEval = new RegressionEvaluator()
//       .setLabelCol(labelCol)
//       .setPredictionCol("prediction")
//       .setMetricName("rmse")

//     val r2Eval = new RegressionEvaluator()
//       .setLabelCol(labelCol)
//       .setPredictionCol("prediction")
//       .setMetricName("r2")

//     // ===============================
//     // Models
//     // ===============================
//     val models: Seq[(String, Pipeline)] = Seq(

//       ("LinearRegression",
//         new Pipeline().setStages(Array(
//           assembler,
//           scaler,
//           new LinearRegression()
//             .setLabelCol(labelCol)
//             .setFeaturesCol("features")
//         ))
//       ),

//       ("RandomForest",
//         new Pipeline().setStages(Array(
//           assembler,
//           scaler,
//           new RandomForestRegressor()
//             .setLabelCol(labelCol)
//             .setFeaturesCol("features")
//             .setNumTrees(200)
//             .setMaxDepth(10)
//             .setSeed(42)
//         ))
//       ),

//       ("GBT",
//         new Pipeline().setStages(Array(
//           assembler,
//           scaler,
//           new GBTRegressor()
//             .setLabelCol(labelCol)
//             .setFeaturesCol("features")
//             .setMaxIter(100)
//             .setMaxDepth(5)
//             .setSeed(42)
//         ))
//       )
//     )

//     // ===============================
//     // Train & evaluate
//     // ===============================
//     models.foreach { case (name, pipeline) =>

//       pw.println(s"\n===============================")
//       pw.println(s"MODEL: $name")
//       pw.println(s"===============================")

//       val model = pipeline.fit(trainDF)

//       val testPred = model.transform(testDF)

//       val rmse = rmseEval.evaluate(testPred)
//       val r2   = r2Eval.evaluate(testPred)

//       pw.println(s"Test RMSE: $rmse")
//       pw.println(s"Test R2  : $r2")

//       model.write.overwrite().save(s"$modelPath/$name")
//     }

//     pw.println("\n2019-only experiment completed successfully.")
//     pw.close()
//   }
// }






























