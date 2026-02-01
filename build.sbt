name := "Functional-Programming-Academic-Project-"

version := "0.1"

scalaVersion := "2.13.16"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.0" % "provided",
  "org.apache.spark" %% "spark-sql"  % "3.5.0" % "provided",
  "org.apache.spark" %% "spark-mllib" % "3.5.1" % "provided"
)
