package edu.classes.mr;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.ToolRunner;

/** WordCount with the number of reducers hard-coded in the driver. */
public class WordCountFixedReducers extends WordCount {

    @Override
    protected Job createJob(String[] args) throws IOException {
        Job job = super.createJob(args);
        job.setJobName("WordCountFixedReducers");
        job.setNumReduceTasks(2);   // highest priority: overrides -D and *-site.xml
        return job;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new WordCountFixedReducers(), args));
    }
}
