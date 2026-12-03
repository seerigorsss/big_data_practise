package edu.classes.hdfs;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IOUtils;

import java.io.IOException;
import java.util.logging.Logger;

/* Hadoop Java API: https://hadoop.apache.org/docs/r3.3.6/api/org/apache/hadoop/fs/FileSystem.html */
public class ReadWriteFile {

    private final static Logger LOGGER = Logger.getGlobal();

    private final FileSystem fs;

    public ReadWriteFile(FileSystem fs) {
        this.fs = fs;
    }

    /** Prints the content of an HDFS file to the console (TODO #1 and #2 of the template). */
    public void displayFileContent(Path filePath) throws IOException {
        // check file existence
        if (!fs.exists(filePath)) {
            LOGGER.warning("File " + filePath + " does not exist");
            return;
        }
        FileStatus status = fs.getFileStatus(filePath);
        if (status.isDirectory()) {
            LOGGER.warning(filePath + " is a directory");
            return;
        }
        LOGGER.info("Reading " + filePath + " (" + status.getLen() + " bytes, block size "
                + status.getBlockSize() + ", replication " + status.getReplication() + ")");
        // write file content to the console
        try (FSDataInputStream in = fs.open(filePath)) {
            IOUtils.copyBytes(in, System.out, 4096, false);
        }
        System.out.flush();
    }

    /** Copies a local file to HDFS, overwriting the destination (TODO #3 of the template). */
    public void copyFromLocalToHDFS(Path srcFilePath, Path dstFilePath) throws IOException {
        Path parent = dstFilePath.getParent();
        if (parent != null && !fs.exists(parent)) {
            fs.mkdirs(parent);
        }
        fs.copyFromLocalFile(false, true, srcFilePath, dstFilePath);
        LOGGER.info("Copied " + srcFilePath + " -> " + dstFilePath
                + " (" + fs.getFileStatus(dstFilePath).getLen() + " bytes)");
    }
}
