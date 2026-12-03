package edu.classes.spark;

import com.google.gson.Gson;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import scala.Tuple2;

import java.io.Serializable;
import java.util.*;

public class WordCountReviewDriver {

    private static final String APP_NAME = "WordCountReviewJavaApp";
    private static final String SEPARATOR = " ";

    // OPTION 2: FlatMapFunction for mapPartitions() to deserialize json records
    public static final class ReviewConverterPartitionFunction implements FlatMapFunction<Iterator<String>, Review> {
        @Override
        public Iterator<Review> call(Iterator<String> records) {
            Gson gson = new Gson();
            List<Review> reviews = new ArrayList<>();
            while (records.hasNext()) {
                reviews.add(gson.fromJson(records.next(), Review.class));
            }
            return reviews.iterator();
        }
    }

    // OPTION 3: serializable converter with a lazily created (transient) Gson instance per executor
    public static final class ReviewConverterRDD implements Serializable {
        private transient Gson gson;

        private Gson getGsonInstance() {
            if (gson == null) gson = new Gson();
            return gson;
        }

        public JavaRDD<Review> fromJson(JavaRDD<String> rdd) {
            return rdd.map(record -> getGsonInstance().fromJson(record, Review.class));
        }
    }

    /** Extract words from a review text */
    private static Iterator<String> extractWords(Review review) {
        if (review == null || review.getReview() == null || review.getReview().isEmpty()) {
            return Collections.emptyIterator();
        }
        return Arrays.asList(review.getReview().split(SEPARATOR)).iterator();
    }

    public static void main(String[] args) {
        if (args.length != 2) {
            System.err.println("Usage: WordCountReviewDriver <input> <output>");
            System.exit(1);
        }

        // TODO from the course: support YARN deployment mode.
        // The master is taken from SPARK_MASTER only if it is set (e.g. local[2] for runs from IDE);
        // otherwise spark-submit --master / spark-defaults.conf decide (yarn, client or cluster mode).
        SparkConf conf = new SparkConf().setAppName(APP_NAME);
        String sparkMaster = System.getenv("SPARK_MASTER");
        if (sparkMaster != null && !sparkMaster.isEmpty()) {
            conf.setMaster(sparkMaster);
        }
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> textFileRDD = sc.textFile(args[0]);

        // OPTION 1: convert text records to Review objects using Gson (one instance per partition)
        JavaRDD<Review> reviewsRDD = textFileRDD.mapPartitions(records -> {
            Gson gson = new Gson();
            List<Review> reviews = new ArrayList<>();
            while (records.hasNext()) {
                reviews.add(gson.fromJson(records.next(), Review.class));
            }
            return reviews.iterator();
        });

        // Count words
        JavaPairRDD<String, Integer> wordCount = reviewsRDD
                .flatMap(WordCountReviewDriver::extractWords)
                .mapToPair(word -> new Tuple2<>(word, 1))
                .reduceByKey(Integer::sum);

        wordCount.saveAsTextFile(args[1]);
        sc.stop();
    }
}
