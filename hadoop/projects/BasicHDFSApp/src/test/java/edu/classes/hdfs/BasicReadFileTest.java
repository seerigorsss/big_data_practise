package edu.classes.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;

import static org.junit.jupiter.api.Assertions.*;

class BasicReadFileTest {

    private static final String HDFS_FILE = "/examples/tests/hadoop/basicreadfile/sample_100_copy.json";
    private static FileSystem fs;
    private static Path filePath;

    @BeforeAll
    static void setUp() throws IOException {
        Configuration conf = BasicWriteFile.setupHDFSConfiguration();
        filePath = new Path(HDFS_FILE);
        fs = FileSystem.get(URI.create(HDFS_FILE), conf);
        fs.copyFromLocalFile(new Path(BasicWriteFileTest.LOCAL_FILE), filePath);
    }

    @Test
    void readHDFSFile_Success() throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream original = System.out;
        System.setOut(new PrintStream(output));
        try {
            BasicReadFile.main(new String[]{HDFS_FILE});
        } finally {
            System.setOut(original);
        }
        String startsWithText = "{\"reviewerID\": \"AO94DHGC771SJ\", \"asin\": \"0528881469\",";
        assertTrue(output.toString().startsWith(startsWithText));
    }

    @AfterAll
    static void tearDown() throws IOException {
        fs.delete(filePath.getParent(), true);
        fs.close();
    }
}
