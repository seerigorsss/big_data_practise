package edu.classes.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.logging.FileHandler;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

public class ReadWriteDriver {

    private static final Logger LOGGER = Logger.getGlobal();

    private static void setupLogger() {
        try {
            FileHandler fileHandler = new FileHandler("./readwrite.log", true);
            fileHandler.setFormatter(new SimpleFormatter());
            LOGGER.addHandler(fileHandler);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    /** TODO #1 of the template: set configuration */
    private static Configuration setupFSConfiguration() {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://localhost:9000");
        conf.setInt("dfs.replication", 1);
        return conf;
    }

    public static void main(String[] args) throws Exception {
        setupLogger();
        LOGGER.info("Started.");

        // TODO #2 of the template: process args
        if (args.length != 2) {
            System.err.println("Usage: ReadWriteDriver <local source file> <HDFS destination file>");
            System.exit(1);
        }
        Path srcFile = new Path("file://" + new java.io.File(args[0]).getAbsolutePath());
        Path dstFile = new Path(args[1]);

        Configuration conf = setupFSConfiguration();
        try (FileSystem fs = FileSystem.get(conf)) {
            ReadWriteFile rwf = new ReadWriteFile(fs);
            rwf.copyFromLocalToHDFS(srcFile, dstFile);
            rwf.displayFileContent(dstFile);
        }
        LOGGER.info("Completed.");
    }
}
