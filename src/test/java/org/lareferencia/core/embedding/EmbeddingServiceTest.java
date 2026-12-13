package org.lareferencia.core.embedding;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.embedding.client.EmbeddingAPIClient;
import org.lareferencia.core.embedding.client.EmbeddingData;
import org.lareferencia.core.embedding.client.EmbeddingResponse;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class EmbeddingServiceTest {
    @Test
    void acceptsOnlyACompleteBatchWithTheConfiguredDimensions() {
        EmbeddingAPIClient client = mock(EmbeddingAPIClient.class);
        EmbeddingService service = new EmbeddingService();
        ReflectionTestUtils.setField(service, "embeddingAPIClient", client);
        ReflectionTestUtils.setField(service, "embeddingModelDimension", 2);

        var first = new EmbeddingData("embedding", List.of(1f, 0f), 0);
        var shortVector = new EmbeddingData("embedding", List.of(1f), 1);
        var second = new EmbeddingData("embedding", List.of(0f, 1f), 1);
        when(client.generateEmbedding(any()))
                .thenReturn(new EmbeddingResponse("list", List.of(first), "model", null))
                .thenReturn(new EmbeddingResponse("list", List.of(first, shortVector), "model", null))
                .thenReturn(new EmbeddingResponse("list", List.of(first, second), "model", null));
        var inputs = List.of("first", "second");
        assertTrue(service.embed(inputs).isEmpty());
        assertTrue(service.embed(inputs).isEmpty());
        assertEquals(List.of(first.getEmbedding(), second.getEmbedding()), service.embed(inputs).orElseThrow());
    }
}
