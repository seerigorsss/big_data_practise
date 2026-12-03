package edu.spark.customsparkudf;

import org.apache.spark.sql.api.java.UDF1;

/** Converts a numerical grade to a letter one: F (< 5) or A. */
public class CategorizeValue implements UDF1<Integer, String> {

    @Override
    public String call(Integer value) throws Exception {
        if (value == null || value < 5) return "F";
        return "A";
    }
}
