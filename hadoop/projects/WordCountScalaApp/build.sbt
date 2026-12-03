name := "WordCountApp"

version := "0.1"

scalaVersion := "2.13.16"

// Hadoop уже есть на кластере, поэтому в jar его не кладём
libraryDependencies += "org.apache.hadoop" % "hadoop-client" % "3.3.6" % "provided"

// Точка входа и имя итогового jar (аналог артефакта word-count-scala-app в IntelliJ)
Compile / mainClass := Some("edu.classes.mr.WordCount")
assembly / mainClass := Some("edu.classes.mr.WordCount")
assembly / assemblyJarName := "word-count-scala-app.jar"
assembly / target := baseDirectory.value / "target"
