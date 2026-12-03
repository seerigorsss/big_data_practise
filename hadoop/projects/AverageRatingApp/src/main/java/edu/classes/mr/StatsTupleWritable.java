package edu.classes.mr;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/** (sum of ratings, number of ratings) tuple: can be combined associatively. */
public class StatsTupleWritable implements Writable {

    private double sum;
    private int count;

    public StatsTupleWritable() {
        this(0d, 0);
    }

    public StatsTupleWritable(double sum, int count) {
        this.sum = sum;
        this.count = count;
    }

    public void set(double sum, int count) {
        this.sum = sum;
        this.count = count;
    }

    public double getSum() { return sum; }

    public int getCount() { return count; }

    /** Serialization */
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeDouble(sum);
        out.writeInt(count);
    }

    /** Deserialization */
    @Override
    public void readFields(DataInput in) throws IOException {
        sum = in.readDouble();
        count = in.readInt();
    }

    /** Output for TextOutputFormat: average rating per product */
    @Override
    public String toString() {
        return String.valueOf(this.sum / this.count);
    }
}
