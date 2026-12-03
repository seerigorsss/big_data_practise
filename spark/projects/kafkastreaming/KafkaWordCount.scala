import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.streaming.kafka010.KafkaUtils
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe

val SPARK_CHECKPOINT_TMP_DIR = "tmp_spark_streaming_kafka"
val SPARK_BATCH_INTERVAL = 10
val KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
val KAFKA_TOPIC = "kafka-word-count"
val TIMEOUT_SEC = sys.env.getOrElse("STREAMING_TIMEOUT", "60").toInt

sc.setLogLevel("OFF")

val ssc = new StreamingContext(sc, Seconds(SPARK_BATCH_INTERVAL))
ssc.checkpoint(SPARK_CHECKPOINT_TMP_DIR)

val kafkaParams = Map[String, Object](
  "bootstrap.servers" -> KAFKA_BOOTSTRAP_SERVERS,
  "key.deserializer" -> classOf[StringDeserializer],
  "value.deserializer" -> classOf[StringDeserializer],
  "group.id" -> "spark-dstream-wordcount",
  "auto.offset.reset" -> "earliest",
  "enable.auto.commit" -> (false: java.lang.Boolean)
)

val kafkaStream = KafkaUtils.createDirectStream[String, String](
  ssc, PreferConsistent, Subscribe[String, String](Array(KAFKA_TOPIC), kafkaParams))

// Update the previous value by new ones
def updateTotalCount(currentCount: Seq[Int], countState: Option[Int]): Option[Int] =
  Some(currentCount.sum + countState.getOrElse(0))

val lines = kafkaStream.map(record => record.value)
val counts = lines.flatMap(_.split("\\s+")).filter(_.nonEmpty).map(word => (word, 1)).reduceByKey(_ + _)
val totalCounts = counts.updateStateByKey(updateTotalCount _)

totalCounts.transform(rdd => rdd.sortBy(-_._2)).print()

ssc.start()
ssc.awaitTerminationOrTimeout(TIMEOUT_SEC * 1000L)
ssc.stop(stopSparkContext = true, stopGracefully = false)
System.exit(0)
