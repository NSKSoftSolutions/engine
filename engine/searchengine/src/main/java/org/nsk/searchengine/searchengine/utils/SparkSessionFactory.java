package org.nsk.searchengine.searchengine.utils;

import org.apache.spark.sql.SparkSession;

public class SparkSessionFactory {

    private static SparkSession sparkSession;

    /**
     * Lazily creates a SparkSession singleton.
     * Reuses the same session across the application.
     */
    public static synchronized SparkSession createSparkSession(
            String appName,
            String master,
            String warehouseDir,
            int shufflePartitions) {

        if (sparkSession == null) {
            // Ensure Hadoop home is set
            String winutilsHome = System.getenv("HADOOP_HOME");
            if ((winutilsHome == null || winutilsHome.isBlank()) &&
                    (System.getProperty("hadoop.home.dir") == null)) {
                System.setProperty("hadoop.home.dir", "C://hadoop-3.3.6");
            }
            System.out.println("hadoop.home.dir=" + System.getProperty("hadoop.home.dir"));

            sparkSession = SparkSession.builder()
                    .appName(appName)
                    .master(master)
                    .config("spark.sql.warehouse.dir", warehouseDir)
                    .config("spark.sql.session.timeZone", "UTC")
                    .config("spark.sql.shuffle.partitions", String.valueOf(shufflePartitions))
                    .config("spark.ui.enabled", "false")
                    .getOrCreate();

            // 🔹 Patch Hadoop FS to bypass Windows native ACLs
            sparkSession.sparkContext()
                    .hadoopConfiguration()
                    .set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");

            System.out.println("✅ Spark Session created: " + sparkSession);
        } else {
            System.out.println("♻️ Using existing Spark Session: " + sparkSession);
        }
        return sparkSession;
    }
}
