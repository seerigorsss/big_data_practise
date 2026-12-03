package edu.classes.mr;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mrunit.mapreduce.MapDriver;
import org.apache.hadoop.mrunit.mapreduce.MapReduceDriver;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

public class AvgRatingTest {

    private MapDriver<Object, Text, Text, StatsTupleWritable> mapDriver;
    private MapReduceDriver<Object, Text, Text, StatsTupleWritable, Text, StatsTupleWritable> mrDriver;

    @Before
    public void setUp() {
        mapDriver = MapDriver.newMapDriver(new AvgRatingMapper());
        mrDriver = MapReduceDriver.newMapReduceDriver(new AvgRatingMapper(), new AvgRatingReducer())
                .withCombiner(new AvgRatingReducer());
    }

    @Test
    public void mapperCountsBadAndGoodRecords() throws Exception {
        mapDriver.withInput(new LongWritable(0), new Text("{\"asin\": \"A1\", \"overall\": 4.0}"));
        mapDriver.withInput(new LongWritable(1), new Text("{\"asin\": \"A1\"}"));
        mapDriver.withInput(new LongWritable(2), new Text("{not a json"));
        List<?> out = mapDriver.run();
        assertEquals(1, out.size());
        assertEquals(1, mapDriver.getCounters().findCounter(ReviewState.CORRECT).getValue());
        assertEquals(1, mapDriver.getCounters().findCounter(ReviewState.MISSING_VALUE).getValue());
        assertEquals(1, mapDriver.getCounters().findCounter(ReviewState.INVALID_JSON).getValue());
        assertEquals(1, mapDriver.getCounters().findCounter(AvgRatingMapper.RATING_INTERVAL_COUNTER_GROUP, "4").getValue());
    }

    @Test
    public void averageIsComputedFromSumsAndCounts() throws Exception {
        mrDriver.withInput(new LongWritable(0), new Text("{\"asin\": \"A1\", \"overall\": 5.0}"));
        mrDriver.withInput(new LongWritable(1), new Text("{\"asin\": \"A1\", \"overall\": 4.0}"));
        mrDriver.withInput(new LongWritable(2), new Text("{\"asin\": \"A1\", \"overall\": 3.0}"));
        mrDriver.withInput(new LongWritable(3), new Text("{\"asin\": \"B2\", \"overall\": 1.0}"));
        List<org.apache.hadoop.mrunit.types.Pair<Text, StatsTupleWritable>> out = mrDriver.run();
        assertEquals(2, out.size());
        assertEquals("A1", out.get(0).getFirst().toString());
        assertEquals("4.0", out.get(0).getSecond().toString());
        assertEquals("1.0", out.get(1).getSecond().toString());
    }
}
