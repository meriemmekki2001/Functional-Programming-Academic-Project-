import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder()
  .appName("LireCSV")
  .master("local[*]")
  .getOrCreate()

val df = spark.read
  .format("csv")
  .option("header", "true")
  .option("inferSchema", "true")
  .load("data/mon_fichier.csv")

df.show(5)
df.printSchema()
