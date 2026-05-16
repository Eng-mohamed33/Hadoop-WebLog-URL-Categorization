package com.bigdata.task3;

import java.net.URI;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class CacheDriver {

    public static void main(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println("Usage: CacheDriver <input_path> <output_path> <cache_file_path>");
            System.err.println("Example:");
            System.err.println("hadoop jar Task3WebLog.jar com.bigdata.task3.CacheDriver /task3/input /task3/output /task3/cache/url_categories.txt");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputPath = args[1];
        String cacheFilePath = args[2];

        Configuration conf = new Configuration();

        Job job = Job.getInstance(conf, "Task 3 - Web Log URL Categorization");

        job.setJarByClass(CacheDriver.class);

        job.setMapperClass(CacheMapper.class);
        job.setReducerClass(CacheReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(inputPath));
        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        job.addCacheFile(new URI(cacheFilePath));

        FileSystem fs = FileSystem.get(conf);
        Path out = new Path(outputPath);

        if (fs.exists(out)) {
            fs.delete(out, true);
        }

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}