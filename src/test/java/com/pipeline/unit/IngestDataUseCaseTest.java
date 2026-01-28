package com.pipeline.unit;

import com.pipeline.application.usecases.DataValidationService;
import com.pipeline.application.usecases.IngestDataUseCase;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataIngestionPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class IngestDataUseCaseTest {
    
    @Mock
    private DataIngestionPort ingestionPort;
    
    @Mock
    private DataValidationService validationService;
    
    private IngestDataUseCase useCase;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        useCase = new IngestDataUseCase(ingestionPort, validationService);
    }

    @Test
    void testExecuteBatch_success() {
        // Arrange
        Map<String, Object> payload = new HashMap<>();
        payload.put("test", "data");
        DataRecord record = new DataRecord(payload, DataSource.KAFKA_STREAM);
        
        when(ingestionPort.ingestBatch()).thenReturn(Stream.of(record));
        when(validationService.validate(any())).thenReturn(true);

        // Act
        List<DataRecord> result = useCase.executeBatch();

        // Assert
        assertEquals(1, result.size());
        assertEquals(DataRecord.RecordStatus.VALIDATED, result.get(0).getStatus());
        verify(ingestionPort).ingestBatch();
        verify(validationService).validate(any());
    }

    @Test
    void testExecuteBatch_filtersInvalidRecords() {
        // Arrange
        Map<String, Object> payload1 = new HashMap<>();
        payload1.put("valid", "data");
        DataRecord validRecord = new DataRecord(payload1, DataSource.KAFKA_STREAM);
        
        Map<String, Object> payload2 = new HashMap<>();
        DataRecord invalidRecord = new DataRecord(payload2, DataSource.KAFKA_STREAM);
        
        when(ingestionPort.ingestBatch())
            .thenReturn(Stream.of(validRecord, invalidRecord));
        when(validationService.validate(validRecord)).thenReturn(true);
        when(validationService.validate(invalidRecord)).thenReturn(false);

        // Act
        List<DataRecord> result = useCase.executeBatch();

        // Assert
        assertEquals(1, result.size());
        assertEquals(validRecord.getId(), result.get(0).getId());
    }
}