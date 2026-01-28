package com.pipeline.unit;

import com.pipeline.application.usecases.TransformDataUseCase;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.models.TransformationRule;
import com.pipeline.domain.ports.DataTransformationPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

class TransformDataUseCaseTest {
    
    @Mock
    private DataTransformationPort transformationPort;
    
    private TransformDataUseCase useCase;
    private List<TransformationRule> rules;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        
        TransformationRule rule1 = new TransformationRule("add-field",
            payload -> {
                var updated = new HashMap<>(payload);
                updated.put("transformed", true);
                return updated;
            }, 1);
        
        rules = List.of(rule1);
        useCase = new TransformDataUseCase(transformationPort, rules);
    }

    @Test
    void testExecuteBatch_appliesRules() {
        // Arrange
        Map<String, Object> payload = new HashMap<>();
        payload.put("original", "data");
        DataRecord record = new DataRecord(payload, DataSource.KAFKA_STREAM);
        
        when(transformationPort.transformBatch(anyList()))
            .thenAnswer(invocation -> invocation.getArgument(0));

        // Act
        List<DataRecord> result = useCase.executeBatch(List.of(record));

        // Assert
        assertEquals(1, result.size());
        assertTrue(result.get(0).getPayload().containsKey("transformed"));
        assertEquals(DataRecord.RecordStatus.TRANSFORMED, result.get(0).getStatus());
        verify(transformationPort).transformBatch(anyList());
    }
}