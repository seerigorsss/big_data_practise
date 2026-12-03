package edu.classes.mr;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.mapreduce.Partitioner;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

/** Composite key: (productId, rating). */
public class RatingKeyWritable implements WritableComparable<RatingKeyWritable> {

    private String productId;
    private Float rating;
    private String separator = "\t";

    public RatingKeyWritable() {
        productId = "";
        rating = 0.0f;
    }

    public RatingKeyWritable(String productId, Float rating) {
        this.productId = productId;
        this.rating = rating;
    }

    public void set(String productId, Float rating) {
        this.productId = productId;
        this.rating = rating;
    }

    public String getProductId() { return productId; }

    public Float getRating() { return rating; }

    public void setSeparator(String separator) { this.separator = separator; }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeString(out, productId);
        out.writeFloat(rating);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        productId = WritableUtils.readString(in);
        rating = in.readFloat();
    }

    @Override
    public String toString() {
        return productId + separator + rating;
    }

    /** Sorting by product ids and then by ratings */
    @Override
    public int compareTo(RatingKeyWritable other) {
        int cmp = productId.compareTo(other.productId);
        if (cmp != 0) return cmp;
        return rating.compareTo(other.rating);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RatingKeyWritable that = (RatingKeyWritable) o;
        return Objects.equals(productId, that.productId) && Objects.equals(rating, that.rating);
    }

    @Override
    public int hashCode() {
        return Objects.hash(productId, rating);
    }

    /** Controls how the keys are sorted before they are passed to the Reducer (uses compareTo). */
    public static class SortComparator extends WritableComparator {
        protected SortComparator() {
            super(RatingKeyWritable.class, true);
        }
    }

    /**
     * Shuffles map outputs to reducers by product ids only, so all ratings of a product
     * go to the same reducer. A Partitioner is used only when there are multiple reducers.
     */
    public static class KeyPartitioner extends Partitioner<RatingKeyWritable, IntWritable> {
        @Override
        public int getPartition(RatingKeyWritable key, IntWritable value, int numPartitions) {
            return Math.abs(key.getProductId().hashCode() % numPartitions);
        }
    }

    /** Controls which keys are grouped together into a single reduce() call: by product id only. */
    public static class GroupComparator extends WritableComparator {
        protected GroupComparator() {
            super(RatingKeyWritable.class, true);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            RatingKeyWritable r1 = (RatingKeyWritable) a;
            RatingKeyWritable r2 = (RatingKeyWritable) b;
            return r1.getProductId().compareTo(r2.getProductId());
        }
    }
}
