package edu.classes.mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class SortedRatingReducer extends Reducer<RatingKeyWritable, IntWritable, RatingKeyWritable, IntWritable> {

    private String separator;
    private final IntWritable outputValue = new IntWritable(0);

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        super.setup(context);
        Configuration conf = context.getConfiguration();
        separator = conf.get("mapreduce.output.textoutputformat.separator", "\t");
    }

    /**
     * Key:
     *  1) sorted pair (productId, rating): without GroupComparator
     *  2) (productId): with GroupComparator. Hadoop reuses the key object while iterating over
     *     values, so after the loop the key holds the last (i.e. the maximum) rating of the group.
     */
    @Override
    public void reduce(RatingKeyWritable key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        key.setSeparator(separator);
        int sum = 0;
        for (IntWritable v : values) {
            sum += v.get();
        }
        outputValue.set(sum);
        context.write(key, outputValue);
    }
}
