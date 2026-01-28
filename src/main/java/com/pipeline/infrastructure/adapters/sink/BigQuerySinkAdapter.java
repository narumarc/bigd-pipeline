package com.pipeline.infrastructure.adapters.sink;

import com.google.cloud.bigquery.*;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.ports.DataSinkPort;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class BigQuerySinkAdapter implements DataSinkPort {
    private final BigQuery bigquery;
    private final String datasetName;
    private final String tableName;

    public BigQuerySinkAdapter(String projectId, String datasetName) {
        this.bigquery = BigQueryOptions.newBuilder()
            .setProjectId(projectId)
            .build()
            .getService();
        this.datasetName = datasetName;
        this.tableName = "pipeline_data";
        
        ensureTableExists();
    }

    @Override
    public CompletableFuture<Void> writeBatch(List<DataRecord> records) {
        return CompletableFuture.runAsync(() -> {
            try {
                TableId tableId = TableId.of(datasetName, tableName);
                List<InsertAllRequest.RowToInsert> rows = new ArrayList<>();
                
                for (DataRecord record : records) {
                    Map<String, Object> rowContent = new HashMap<>();
                    rowContent.put("id", record.getId());
                    rowContent.put("source", record.getSource().getType());
                    rowContent.put("timestamp", record.getTimestamp().toString());
                    rowContent.put("status", record.getStatus().name());
                    rowContent.put("payload", record.getPayload().toString());
                    
                    rows.add(InsertAllRequest.RowToInsert.of(record.getId(), rowContent));
                }
                
                InsertAllRequest insertRequest = InsertAllRequest.newBuilder(tableId)
                    .setRows(rows)
                    .build();
                
                InsertAllResponse response = bigquery.insertAll(insertRequest);
                
                if (response.hasErrors()) {
                    throw new RuntimeException("BigQuery insert failed: " + 
                        response.getInsertErrors());
                }
            } catch (Exception e) {
                throw new RuntimeException("BigQuery write failed", e);
            }
        });
    }

    @Override
    public CompletableFuture<Void> writeStream(DataRecord record) {
        return writeBatch(List.of(record));
    }

    @Override
    public void flush() {
        // BigQuery handles flushing automatically
    }

    private void ensureTableExists() {
        TableId tableId = TableId.of(datasetName, tableName);
        
        if (bigquery.getTable(tableId) == null) {
            Schema schema = Schema.of(
                Field.of("id", StandardSQLTypeName.STRING),
                Field.of("source", StandardSQLTypeName.STRING),
                Field.of("timestamp", StandardSQLTypeName.STRING),
                Field.of("status", StandardSQLTypeName.STRING),
                Field.of("payload", StandardSQLTypeName.STRING)
            );
            
            TableDefinition tableDefinition = StandardTableDefinition.of(schema);
            TableInfo tableInfo = TableInfo.newBuilder(tableId, tableDefinition).build();
            bigquery.create(tableInfo);
        }
    }
}
