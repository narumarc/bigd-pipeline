package com.pipeline.infrastructure.adapters.transformation;

import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataTransformationPort;
import com.pipeline.infrastructure.config.SparkConfig; 
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.SparkSession;
import org.springframework.beans.factory.annotation.Autowired;  
import org.springframework.stereotype.Component;  

import java.io.Serializable;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Component 
public class SparkTransformationAdapter implements DataTransformationPort {
    private final SparkSession spark;
    private final JavaSparkContext sc;

    public SparkTransformationAdapter(String appName) {
        this.spark = SparkSession.builder()
            .appName(appName)
            .master("local[*]")
            .getOrCreate();
        this.sc = new JavaSparkContext(spark.sparkContext());
    }
 @Autowired
    public SparkTransformationAdapter(SparkConfig sparkConfig) {
        initializeSpark(sparkConfig.getAppName(), sparkConfig.getMaster());
    }
     private void initializeSpark(String appName, String master) {
        this.spark = SparkSession.builder()
            .appName(appName)
            .master(master)
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .getOrCreate();
        this.sc = new JavaSparkContext(spark.sparkContext());
    }
    @Override
    public List<DataRecord> transformBatch(List<DataRecord> records) {
        JavaRDD<DataRecord> rdd = sc.parallelize(records);
        
        return rdd
            .map(this::enrichRecord)
            .map(this::aggregateData)
            .collect();
    }

    @Override
    public CompletableFuture<DataRecord> transformAsync(DataRecord record) {
        return CompletableFuture.supplyAsync(() -> {
            DataRecord enriched = enrichRecord(record);
            return aggregateData(enriched);
        });
    }

    private DataRecord enrichRecord(DataRecord record) {
        var enrichedPayload = new java.util.HashMap<>(record.getPayload());
        enrichedPayload.put("processed_by", "spark");
        enrichedPayload.put("enriched_at", System.currentTimeMillis());
        
        return record.withPayload(enrichedPayload)
                    .withStatus(DataRecord.RecordStatus.ENRICHED);
    }

    private DataRecord aggregateData(DataRecord record) {
        // Perform aggregations, joins, or complex transformations
        return record;
    }

    public void close() {
        spark.stop();
    }
}