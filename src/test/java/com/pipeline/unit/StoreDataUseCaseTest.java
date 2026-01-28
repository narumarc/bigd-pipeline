package com.pipeline.unit;

import com.pipeline.application.usecases.StoreDataUseCase;
import com.pipeline.domain.models.DataRecord;
import com.pipeline.domain.models.DataSource;
import com.pipeline.domain.ports.DataSinkPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

class StoreDataUseCaseTest {
    
    @Mock
    private DataSinkPort sinkPort;
    
    private StoreDataUseCase useCase;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        useCase = new StoreDataUseCase(sinkPort);
    }

    @Test
    void testExecuteBatch_success() {
        // Arrange
        Map<String, Object> payload = new HashMap<>();
        payload.put("test", "data");
        DataRecord record = new DataRecord(payload, DataSource.KAFKA_STREAM);
        
        when(sinkPort.writeBatch(anyList()))
            .thenReturn(CompletableFuture.completedFuture(null));

        // Act
        useCase.executeBatch(List.of(record)).join();

        // Assert
        verify(sinkPort).writeBatch(anyList());
    }

    @Test
    void testFlush_callsSinkFlush() {
        // Act
        useCase.flush();

        // Assert
        verify(sinkPort).flush();
    }
}
