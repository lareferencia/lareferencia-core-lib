package org.lareferencia.core.task;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.lareferencia.core.domain.ApplicationAction;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.NetworkActionConfiguration;
import org.lareferencia.core.repository.jpa.NetworkActionConfigurationRepository;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.springframework.test.util.ReflectionTestUtils;

import com.fasterxml.jackson.databind.ObjectMapper;

/** Exercise the startup path with real policy resolution and in-memory repository doubles. */
class NetworkActionStartupTest {
    private static final String ACTION = "HARVESTING_ACTION";
    private static final String OPTION = "FORCE_FULL_HARVESTING";
    private final ObjectMapper json = new ObjectMapper();
    private final Network network = new Network();
    private final ApplicationAction application = new ApplicationAction();
    private final NetworkActionConfiguration saved = new NetworkActionConfiguration();
    private final NetworkActionConfigurationRepository repository = mock(NetworkActionConfigurationRepository.class);
    private final NetworkActionkManager manager = new NetworkActionkManager();
    private NetworkActionConfigurationService policies;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(network, "id", 1L);
        application.setId(2L);
        application.setConfiguration(json.createObjectNode().put(OPTION, true));
        saved.setId(3L);
        saved.setNetwork(network);
        saved.setApplicationAction(application);
        saved.setEnabled(false);
        saved.setScheduleEnabled(true);
        saved.setConfiguration(json.createObjectNode());
        saved.setUpdatedBy("operator");
        when(repository.findByNetworkIdAndApplicationActionId(1L, 2L)).thenReturn(Optional.of(saved));

        var option = new NetworkProperty();
        option.setName(OPTION);
        var action = new NetworkAction();
        action.setName(ACTION);
        action.setRunOnSchedule(true);
        action.setAllwaysRunOnSchedule(true);
        action.setProperties(List.of(option));
        var executor = mock(INetworkActionExecutor.class);
        when(executor.getEngineType()).thenReturn("legacy");
        when(executor.getAvailableActions()).thenReturn(List.of(action));
        var catalog = mock(ApplicationActionCatalogService.class);
        when(catalog.require("legacy", ACTION)).thenReturn(application);
        var networks = mock(NetworkRepository.class);
        when(networks.findAll()).thenReturn(List.of(network));
        policies = new NetworkActionConfigurationService(repository, catalog, json);
        ReflectionTestUtils.setField(manager, "executor", executor);
        ReflectionTestUtils.setField(manager, "actionCatalog", catalog);
        ReflectionTestUtils.setField(manager, "workerConfiguration", mock(ApplicationWorkerConfigurationService.class));
        ReflectionTestUtils.setField(manager, "networkRepository", networks);
        ReflectionTestUtils.setField(manager, "networkActionConfiguration", policies);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void inheritedOptionsFollowGlobalChangesAcrossRestarts(boolean global) {
        if (!global) network.getProperties().put(OPTION, true);
        application.setConfiguration(json.createObjectNode().put(OPTION, global));
        manager.initialize();
        assertEquals(global, forceFullHarvest());

        application.setConfiguration(json.createObjectNode().put(OPTION, !global));
        manager.initialize();
        assertEquals(!global, forceFullHarvest());
        assertEquals(json.createObjectNode(), saved.getConfiguration());
        assertFalse(saved.isEnabled());
        assertTrue(saved.isScheduleEnabled());
        assertEquals("operator", saved.getUpdatedBy());
        verify(repository, never()).save(any());
    }

    @Test
    void partialPolicyKeepsExplicitOptionsAndLegacyFallbackWithoutCopyingIt() {
        application.setConfiguration(json.createObjectNode());
        network.getProperties().put(OPTION, true);
        saved.setConfiguration(json.createObjectNode().put("customOption", false));
        manager.initialize();
        assertTrue(forceFullHarvest());
        assertEquals(json.createObjectNode().put("customOption", false), saved.getConfiguration());
        assertEquals("operator", saved.getUpdatedBy());
        verify(repository, never()).save(any());
    }

    @Test
    void explicitFalseOverridesBothGlobalAndHistoricalTrue() {
        network.getProperties().put(OPTION, true);
        saved.setConfiguration(json.createObjectNode().put(OPTION, false));
        manager.initialize();
        assertFalse(forceFullHarvest());
        assertEquals("operator", saved.getUpdatedBy());
        verify(repository, never()).save(any());
    }

    @Test
    void nullConfigurationIsNormalizedOnlyOnceWithoutChangingTheEditor() {
        saved.setConfiguration(json.nullNode());
        manager.initialize();
        manager.initialize();
        assertEquals(json.createObjectNode(), saved.getConfiguration());
        assertEquals("operator", saved.getUpdatedBy());
        assertTrue(forceFullHarvest());
        verify(repository).save(saved);
    }

    @Test
    void missingPolicyStillUsesHistoricalOptionsAndInitialSchedule() {
        when(repository.findByNetworkIdAndApplicationActionId(1L, 2L)).thenReturn(Optional.empty());
        network.getProperties().put(OPTION, true);
        manager.initialize();
        verify(repository).save(argThat(row -> row.getNetwork() == network
                && row.getApplicationAction() == application && row.isEnabled() && row.isScheduleEnabled()
                && row.getConfiguration().equals(json.createObjectNode().put(OPTION, true))
                && "system:legacy-migration".equals(row.getUpdatedBy())));
    }

    private boolean forceFullHarvest() {
        var options = policies.effectiveConfiguration(network, "legacy", ACTION);
        return new NetworkRunningContext(network, ACTION, options).getBooleanActionOption(OPTION, OPTION, false);
    }
}
