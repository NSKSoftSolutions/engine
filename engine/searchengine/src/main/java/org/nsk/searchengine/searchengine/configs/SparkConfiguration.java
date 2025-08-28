package org.nsk.searchengine.searchengine.configs;

import org.apache.spark.sql.SparkSession;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SparkConfiguration {

    @Value("${spark.appName}")
    private String appName;

    @Value("${spark.master}")
    private String master;

    @Value("${spark.warehouseDir}")
    private String warehouseDir;

    @Value("${spark.shufflePartitions:4}")
    private int shufflePartitions;

    @Value("${spark.hadoop.hadoop.home.dir}")
    private String hadoopHome; // <-- injected from application.properties

    @Bean
    public SparkSession sparkSession() {
        // ✅ Ensure Hadoop home is set before Spark initializes
        System.out.println("hadoop home: " + hadoopHome);
        if (hadoopHome != null && !hadoopHome.isBlank()) {
            System.setProperty("hadoop.home.dir", hadoopHome);
            System.out.println(">>>> Using Hadoop home dir: " + hadoopHome);
        } else if (System.getenv("HADOOP_HOME") != null) {
            System.setProperty("hadoop.home.dir", System.getenv("HADOOP_HOME"));
            System.out.println(">>>> Using HADOOP_HOME from env: " + System.getenv("HADOOP_HOME"));
        } else {
            throw new IllegalStateException("HADOOP_HOME / hadoop.home.dir not set! Please configure it.");
        }


        return SparkSession.builder()
                .appName(appName)
                .master(master)
                .config("spark.sql.warehouse.dir", warehouseDir)
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", String.valueOf(shufflePartitions))
                .config("spark.hadoop.fs.file.impl.disable.cache", "true")
                .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .getOrCreate();
    }
}
