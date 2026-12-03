package edu.classes.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;

import static org.junit.jupiter.api.Assertions.*;

class BasicWriteFileTest {

    static final String LOCAL_FILE = System.getProperty("user.home")
            + "/BigDataProcSystems_practice/hadoop/data/samples_100.json";
    private static final String TEST_DIR = "/examples/tests/hadoop/basicwritefile";
    private static Configuration conf;

    @BeforeAll
    static void setUp() {
        conf = BasicWriteFile.setupHDFSConfiguration();
    }

    @Test
    void copyLocalFileToHDFS_Success() throws Exception {
        final String hdfs = TEST_DIR + "/sample_100_copy.json";
        Path hdfsPath = new Path(hdfs);
        FileSystem fs = FileSystem.get(URI.create(hdfs), conf);

        assertFalse(fs.exists(hdfsPath));
        BasicWriteFile.main(new String[]{LOCAL_FILE, hdfs});
        assertTrue(fs.exists(hdfsPath));
        assertEquals(1, fs.getReplication(hdfsPath));
        assertEquals(16777216L, fs.getFileStatus(hdfsPath).getBlockSize());

        fs.delete(hdfsPath, true);
        assertFalse(fs.exists(hdfsPath));
    }

    @AfterAll
    static void tearDown() throws IOException {
        Path hdfsPath = new Path(TEST_DIR);
        FileSystem fs = FileSystem.get(URI.create(TEST_DIR), conf);
        if (fs.exists(hdfsPath)) fs.delete(hdfsPath, true);
    }
}
