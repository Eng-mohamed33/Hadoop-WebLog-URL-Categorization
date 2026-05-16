package com.bigdata.task3;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class CacheMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Map<String, String> urlCategoryMap = new HashMap<String, String>();

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    private long skippedMalformed = 0;
    private long skippedInvalidNumber = 0;
    private long processedRecords = 0;

    @Override
    protected void setup(Context context) {
        try {
            URI[] cacheFiles = context.getCacheFiles();

            if (cacheFiles == null || cacheFiles.length == 0) {
                throw new RuntimeException("Cache file not found. Please add url_categories.txt using job.addCacheFile()");
            }

            FileSystem fs = FileSystem.get(context.getConfiguration());

            for (URI cacheFileUri : cacheFiles) {
                Path cachePath = new Path(cacheFileUri.toString());

                FSDataInputStream inputStream = fs.open(cachePath);
                BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream));

                String line;

                while ((line = reader.readLine()) != null) {
                    line = line.trim();

                    if (line.isEmpty()) {
                        continue;
                    }

                    String[] parts = line.split(",", -1);

                    if (parts.length < 2) {
                        continue;
                    }

                    String urlPattern = parts[0].trim();
                    String category = parts[1].trim();

                    if (!urlPattern.isEmpty() && !category.isEmpty()) {
                        urlCategoryMap.put(urlPattern, category);
                    }
                }

                reader.close();
            }

            System.out.println("Loaded URL categories: " + urlCategoryMap.size());

        } catch (Exception e) {
            throw new RuntimeException("Error loading cache file in setup(): " + e.getMessage(), e);
        }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) {
        String line = value.toString().trim();

        if (line.isEmpty()) {
            skippedMalformed++;
            return;
        }

        String[] parts = line.split(",", -1);

        if (parts.length < 4) {
            skippedMalformed++;
            return;
        }

        String requestId = parts[0].trim();
        String urlPath = parts[1].trim();
        String responseTimeString = parts[2].trim();
        String statusCodeString = parts[3].trim();

        if (requestId.isEmpty() || urlPath.isEmpty() || responseTimeString.isEmpty() || statusCodeString.isEmpty()) {
            skippedMalformed++;
            return;
        }

        int responseTimeMs;
        int statusCode;

        try {
            responseTimeMs = Integer.parseInt(responseTimeString);
            statusCode = Integer.parseInt(statusCodeString);
        } catch (NumberFormatException e) {
            skippedInvalidNumber++;
            return;
        }

        if (responseTimeMs < 0 || statusCode < 100 || statusCode > 599) {
            skippedInvalidNumber++;
            return;
        }

        String category = urlCategoryMap.get(urlPath);

        if (category == null) {
            category = "OTHER";
        }

        outKey.set(category);
        outValue.set(responseTimeMs + "|" + statusCode);

        try {
            context.write(outKey, outValue);
            processedRecords++;
        } catch (Exception e) {
            throw new RuntimeException("Error writing mapper output", e);
        }
    }

    @Override
    protected void cleanup(Context context) {
        System.out.println("Mapper processed records: " + processedRecords);
        System.out.println("Mapper skipped malformed lines: " + skippedMalformed);
        System.out.println("Mapper skipped invalid numeric lines: " + skippedInvalidNumber);

        context.getCounter("WEB_LOG_COUNTERS", "PROCESSED_RECORDS").increment(processedRecords);
        context.getCounter("WEB_LOG_COUNTERS", "SKIPPED_MALFORMED").increment(skippedMalformed);
        context.getCounter("WEB_LOG_COUNTERS", "SKIPPED_INVALID_NUMERIC").increment(skippedInvalidNumber);

        urlCategoryMap.clear();
    }
}