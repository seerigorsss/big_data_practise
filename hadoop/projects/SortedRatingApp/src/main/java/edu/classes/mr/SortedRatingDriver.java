package edu.classes.mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class SortedRatingDriver extends Configured implements Tool {

    public static final String GROUPING_OPTION = "sortedrating.grouping";

    @Override
    public int run(String[] args) throws Exception {
        boolean grouping = getConf().getBoolean(GROUPING_OPTION, false);
        Job job = Job.getInstance(getConf(), grouping ? "SortedRatingApp-grouped" : "SortedRatingApp");

        FileInputFormat.addInputPath(job, new Path(args[0]));
        job.setInputFormatClass(TextInputFormat.class);

        job.setJarByClass(SortedRatingDriver.class);
        job.setMapperClass(SortedRatingMapper.class);
        job.setPartitionerClass(RatingKeyWritable.KeyPartitioner.class);
        job.setSortComparatorClass(RatingKeyWritable.SortComparator.class);
        if (grouping) {
            job.setGroupingComparatorClass(RatingKeyWritable.GroupComparator.class);
        }
        job.setCombinerClass(SortedRatingReducer.class);
        job.setReducerClass(SortedRatingReducer.class);

        job.setOutputKeyClass(RatingKeyWritable.class);
        job.setOutputValueClass(IntWritable.class);
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        job.setOutputFormatClass(TextOutputFormat.class);

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.setStrings("mapreduce.output.textoutputformat.separator", "\t");
        System.exit(ToolRunner.run(conf, new SortedRatingDriver(), args));
    }
}
