package org.nsk.searchengine.searchengine.services;

import org.apache.spark.sql.*;
import org.nsk.searchengine.searchengine.utils.SparkSessionFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

@Service
public class ParquetTransferService {

    private final SparkSession spark;

    @Value("${parquet.baseDir}")
    private String defaultBaseDir;

    public ParquetTransferService(@Value("${spark.appName}") String appName,
                                  @Value("${spark.master}") String master,
                                  @Value("${spark.warehouseDir}") String warehouseDir,
                                  @Value("${spark.shufflePartitions:4}") int shufflePartitions,
                                  @Value("${parquet.baseDir}") String defaultBaseDir) {
        this.spark = SparkSessionFactory.createSparkSession(appName, master, warehouseDir, shufflePartitions);
        this.defaultBaseDir = defaultBaseDir;
    }
    /**
     * Loads from MySQL using Spark JDBC and writes to Parquet.
     */
    public Map<String, Object> exportToParquet(String schema, String table, String outDir) {
        String host = System.getProperty("mysql.host", System.getenv().getOrDefault("MYSQL_HOST", "localhost"));
        String port = System.getProperty("mysql.port", System.getenv().getOrDefault("MYSQL_PORT", "3306"));
        String user = System.getProperty("spring.datasource.username", System.getenv().getOrDefault("SPRING_DATASOURCE_USERNAME", "root"));
        String password = System.getProperty("spring.datasource.password", System.getenv().getOrDefault("SPRING_DATASOURCE_PASSWORD", "root"));

        String jdbcUrl = String.format("jdbc:mysql://%s:%s/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC",
                host, port, schema);

        if (outDir == null || outDir.isBlank()) {
            outDir = Path.of(defaultBaseDir, schema + "_" + table).toString();
            System.out.println("outDir: " + outDir);
        }
        try {
            Files.createDirectories(Path.of(outDir));
        } catch (Exception e) {
            throw new RuntimeException("Failed to create output dir: " + outDir, e);
        }

        String dbTable = String.format("`%s`.`%s`", schema, table);

        // ✅ Reuse existing SparkSession, don’t recreate!
        Dataset<Row> df = spark.read()
                .format("jdbc")
                .option("url", jdbcUrl)
                .option("dbtable", dbTable)
                .option("user", user)
                .option("password", password)
                .option("driver", "com.mysql.cj.jdbc.Driver")
                .option("fetchsize", "5000")
                .load();

        long count = df.count();
        System.out.println("output Directory: " + outDir);

        df.write()
                .mode(SaveMode.Overwrite)
                .parquet(outDir);

        Map<String, Object> result = new HashMap<>();
        result.put("rowsExported", count);
        result.put("outputDir", outDir);
        return result;
    }

    public List<String> readParquetPreview(String parquetDir, int limit) {
        Dataset<Row> df = spark.read().parquet(parquetDir);
        return df.limit(limit).toJSON().collectAsList();
    }
}
