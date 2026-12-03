package edu.classes.mr;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class AvgRatingMapper extends Mapper<Object, Text, Text, StatsTupleWritable> {

    final static String RATING_INTERVAL_COUNTER_GROUP = "RATING INTERVALS";

    private final Text productId = new Text();
    private final StatsTupleWritable ratingTuple = new StatsTupleWritable();
    private final Gson gson = new Gson();

    @Override
    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        Review review;
        try {
            review = gson.fromJson(value.toString(), Review.class);
        } catch (JsonParseException e) {
            // malformed json
            context.getCounter(ReviewState.INVALID_JSON).increment(1);
            return;
        }
        if (review == null || review.getProductId() == null || review.getRating() == null) {
            // json with missing values
            context.getCounter(ReviewState.MISSING_VALUE).increment(1);
            return;
        }

        productId.set(review.getProductId());
        ratingTuple.set(review.getRating(), 1);
        context.write(productId, ratingTuple);
        context.getCounter(ReviewState.CORRECT).increment(1);

        // Rating interval counter
        float rating = review.getRating();
        String interval;
        if (rating > 4.0) {
            interval = "5";
        } else if (rating > 3.0) {
            interval = "4";        // the course code used "3" here
        } else if (rating > 2.0) {
            interval = "3";
        } else if (rating > 1.0) {
            interval = "2";
        } else {
            interval = "1";
        }
        context.getCounter(RATING_INTERVAL_COUNTER_GROUP, interval).increment(1);
    }
}
