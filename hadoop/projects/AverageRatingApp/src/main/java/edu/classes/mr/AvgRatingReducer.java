package edu.classes.mr;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/** Used both as a combiner (partial sums) and as a reducer (final sums). */
public class AvgRatingReducer extends Reducer<Text, StatsTupleWritable, Text, StatsTupleWritable> {

    private final StatsTupleWritable result = new StatsTupleWritable();

    @Override
    public void reduce(Text key, Iterable<StatsTupleWritable> values, Context context)
            throws IOException, InterruptedException {
        double sum = 0.0;
        int count = 0;
        for (StatsTupleWritable val : values) {
            sum += val.getSum();
            count += val.getCount();
        }
        result.set(sum, count);
        // TextOutputFormat writes result.toString(), i.e. the average
        context.write(key, result);
    }
}
