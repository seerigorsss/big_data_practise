package edu.classes.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.util.Progressable;

import java.io.BufferedInputStream;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;

/**
 * The BasicWriteFile provides functionality for copying local files to HDFS.
 */
public class BasicWriteFile {

    /** Setup HDFS configuration */
    static Configuration setupHDFSConfiguration() {
        Configuration conf = new Configuration();
        // Set file system as destination
        conf.set("fs.defaultFS", "hdfs://localhost:9000");
        // Set block size: 16MB (instead of 128MB by default)
        conf.setInt("dfs.block.size", 16777216);
        // Single-node cluster: one replica. Without this line a client that does not
        // see hdfs-site.xml (e.g. unit tests) would request the default 3 replicas.
        conf.setInt("dfs.replication", 1);
        return conf;
    }

    public static void main(String[] args) throws Exception {
        String localPath = args[0]; /* path of local file */
        String hdfsPath = args[1];  /* HDFS path */

        InputStream in = new BufferedInputStream(new FileInputStream(localPath));
        Configuration conf = setupHDFSConfiguration();
        FileSystem fs = FileSystem.get(URI.create(hdfsPath), conf);

        System.out.println("Start copying:");
        // Create output stream to write the local file into HDFS
        OutputStream out = fs.create(new Path(hdfsPath), new Progressable() {
            @Override
            public void progress() {
                System.out.print(".");
            }
        });
        // Write the local file
        IOUtils.copyBytes(in, out, 4096, true);
        System.out.println("\nCopying completed.");
    }
}
