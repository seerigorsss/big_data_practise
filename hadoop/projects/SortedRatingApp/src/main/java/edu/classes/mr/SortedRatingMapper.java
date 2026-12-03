package edu.classes.mr;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/** (offset, json) -> ((productId, rating), 1) */
public class SortedRatingMapper extends Mapper<Object, Text, RatingKeyWritable, IntWritable> {

    private final RatingKeyWritable outputKey = new RatingKeyWritable();
    private final IntWritable one = new IntWritable(1);
    private final Gson gson = new Gson();

    @Override
    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        Review review;
        try {
            review = gson.fromJson(value.toString(), Review.class);
        } catch (JsonParseException e) {
            context.getCounter(ReviewState.INVALID_JSON).increment(1);
            return;
        }
        if (review == null || review.getProductId() == null || review.getRating() == null) {
            context.getCounter(ReviewState.MISSING_VALUE).increment(1);
            return;
        }
        outputKey.set(review.getProductId(), review.getRating());
        context.write(outputKey, one);
        context.getCounter(ReviewState.CORRECT).increment(1);
    }
}
