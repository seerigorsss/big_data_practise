package edu.classes.mr

import java.io.IOException
import java.lang.Iterable
import java.util.StringTokenizer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.{IntWritable, LongWritable, Text}
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat
import org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}
import org.apache.hadoop.util.GenericOptionsParser

import scala.jdk.CollectionConverters._

class TokenizerMapper extends Mapper[LongWritable, Text, Text, IntWritable] {

  val word = new Text

  @throws[IOException]
  @throws[InterruptedException]
  override def map(key: LongWritable, value: Text,
                   context: Mapper[LongWritable, Text, Text, IntWritable]#Context): Unit = {
    // Split a string to words
    val itr = new StringTokenizer(value.toString)
    while (itr.hasMoreTokens) {
      word.set(itr.nextToken)
      // Emit the key-value pair: (word, 1)
      context.write(word, TokenizerMapper.one)
    }
  }
}

object TokenizerMapper {
  final val one = new IntWritable(1)
}

class IntSumReducer extends Reducer[Text, IntWritable, Text, IntWritable] {

  private val result = new IntWritable

  @throws[IOException]
  @throws[InterruptedException]
  override def reduce(key: Text, values: Iterable[IntWritable],
                      context: Reducer[Text, IntWritable, Text, IntWritable]#Context): Unit = {
    val sum = values.asScala.foldLeft(0)((acc, value) => acc + value.get())
    result.set(sum)
    context.write(key, result)
  }
}

object WordCount {

  def main(args: Array[String]): Unit = {
    val conf = new Configuration()
    // Generic options (-D key=value) are applied to conf, the rest are app arguments
    val otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs

    val job = Job.getInstance(conf, "WordCountScalaApp")
    job.setJarByClass(this.getClass)
    job.setMapperClass(classOf[TokenizerMapper])
    job.setCombinerClass(classOf[IntSumReducer])
    job.setReducerClass(classOf[IntSumReducer])
    job.setOutputKeyClass(classOf[Text])
    job.setOutputValueClass(classOf[IntWritable])
    FileInputFormat.addInputPath(job, new Path(otherArgs(0)))
    FileOutputFormat.setOutputPath(job, new Path(otherArgs(1)))

    System.exit(if (job.waitForCompletion(true)) 0 else 1)
  }
}
