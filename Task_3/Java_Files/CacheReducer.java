package com.bigdata.task3;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class CacheReducer extends Reducer<Text, Text, Text, Text> {

    private final Text result = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long requestCount = 0;
        long sumResponseTime = 0;
        long errorCount = 0;

        for (Text value : values) {
            String[] parts = value.toString().split("\\|", -1);

            if (parts.length != 2) {
                context.getCounter("WEB_LOG_COUNTERS", "REDUCER_SKIPPED_BAD_VALUE").increment(1);
                continue;
            }

            try {
                int responseTimeMs = Integer.parseInt(parts[0].trim());
                int statusCode = Integer.parseInt(parts[1].trim());

                requestCount++;
                sumResponseTime += responseTimeMs;

                if (statusCode >= 400) {
                    errorCount++;
                }

            } catch (NumberFormatException e) {
                context.getCounter("WEB_LOG_COUNTERS", "REDUCER_SKIPPED_INVALID_NUMBER").increment(1);
            }
        }

        if (requestCount > 0) {
            long avgResponseTime = sumResponseTime / requestCount;

            result.set(requestCount + "\t" + avgResponseTime + "\t" + errorCount);
            context.write(key, result);
        }
    }
}