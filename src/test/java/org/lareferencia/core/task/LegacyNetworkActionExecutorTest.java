package org.lareferencia.core.task;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.worker.BaseWorker;
import org.lareferencia.core.worker.IWorker;
import org.lareferencia.core.worker.NetworkRunningContext;
import org.lareferencia.core.worker.management.MetadataOrphanCleanupWorker;
import org.lareferencia.core.worker.management.NetworkCleanWorker;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationContext;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class LegacyNetworkActionExecutorTest {
    private TaskManager tasks;
    private ApplicationContext context;
    private LegacyNetworkActionExecutor executor;
    private ApplicationActionCatalogService catalogue;
    private NetworkActionConfigurationService configuration;
    private WorkerConfigurationApplier applier;
    private NetworkAction action;
    private Network network;
    private NetworkRepository networks;

    @BeforeEach void setUp() {
        tasks = mock(TaskManager.class);
        context = mock(ApplicationContext.class);
        catalogue = mock(ApplicationActionCatalogService.class);
        configuration = mock(NetworkActionConfigurationService.class);
        applier = mock(WorkerConfigurationApplier.class);
        networks = mock(NetworkRepository.class);
        executor = new LegacyNetworkActionExecutor(tasks, context, networks, catalogue, configuration, applier);
        action = new NetworkAction();
        action.setName("EXAMPLE");
        action.setWorkers(List.of("first", "second"));
        executor.setActions(List.of(action));
        network = new Network();
        org.springframework.test.util.ReflectionTestUtils.setField(network, "id", 1L);
        network.setAcronym("TEST");
    }

    @Test void missingThesisFilterRejectsTheEntirePlanAtSubmissionAndAtCronTime() {
        var thesis = new WorkerConfigurationDescriptor();
        thesis.setKey("thesisIndexer");
        thesis.setBeanName("frontendIndexerWorker");
        var index = new NetworkAction();
        index.setName("THESIS_INDEXING_ACTION");
        var step = new WorkerStep(thesis, "INDEX");
        index.setSteps(List.of(step));
        action.setWorkers(List.of("first"));
        executor.setActions(List.of(action, index));
        when(catalogue.order(eq("legacy"), anyList())).thenAnswer(call -> call.getArgument(1));
        when(catalogue.isEffectivelyEnabled(eq("legacy"), anyString())).thenReturn(true);
        when(configuration.canSchedule(eq(network), eq("legacy"), any())).thenReturn(true);
        when(context.getBean(anyString())).thenAnswer(call -> new Worker());
        doThrow(new ApplicationActionPolicyException("THESIS_FILTER_REQUIRED", "Review the thesis filter"))
                .when(applier).apply(any(), eq("legacy"), eq(step));

        assertEquals("THESIS_FILTER_REQUIRED", assertThrows(ApplicationActionPolicyException.class,
                () -> executor.submitAllActions(network)).getCode());
        network.setScheduleCronExpression("0 * * * * *");
        when(networks.findById(network.getId())).thenReturn(Optional.of(network));
        executor.scheduleNetwork(network);
        ArgumentCaptor<Supplier<List<IWorker<?>>>> factory = ArgumentCaptor.captor();
        verify(tasks).scheduleWorkers(anyString(), anyString(), factory.capture(), anyString());
        assertEquals("THESIS_FILTER_REQUIRED", assertThrows(ApplicationActionPolicyException.class,
                () -> factory.getValue().get()).getCode());
        verify(context, times(2)).getBean("first");
        verify(tasks, never()).submitWorkers(anyList());
    }

    @Test void automaticPlanSkipsOnlyTheActionWhoseSettingsEnableSourceDeletion() {
        var next = new NetworkAction();
        next.setName("NEXT");
        next.setWorkers(List.of("third"));
        executor.setActions(List.of(action, next));
        when(catalogue.order(eq("legacy"), anyList())).thenAnswer(call -> call.getArgument(1));
        when(catalogue.isEffectivelyEnabled(eq("legacy"), anyString())).thenReturn(true);
        when(configuration.canSchedule(eq(network), eq("legacy"), any())).thenReturn(true);
        var first = new Worker();
        var cleaner = new NetworkCleanWorker();
        var third = new Worker();
        when(context.getBean("first")).thenReturn(first);
        when(context.getBean("second")).thenReturn(cleaner);
        when(context.getBean("third")).thenReturn(third);
        doAnswer(call -> {
            cleaner.setDeleteEntireNetwork(true);
            return null;
        }).when(applier).apply(eq(cleaner), eq("legacy"), any(WorkerStep.class));
        when(tasks.submitWorkers(anyList())).thenReturn(new TaskSubmission("plan", true, List.of("1"),
                List.of(TaskManager.WorkerLaunchResult.RUNNING), null));

        executor.submitAllActions(network);
        verify(tasks).submitWorkers(List.of(third));
        assertTrue(cleaner.isDeleteEntireNetwork());

        // A fresh worker with ordinary settings remains eligible for automatic cleanup.
        var routine = new NetworkCleanWorker();
        when(context.getBean("second")).thenReturn(routine);
        executor.submitAllActions(network);
        verify(tasks).submitWorkers(List.of(first, routine, third));
    }

    @Test void orphanCleanupUnderCustomBeanNamesRunsOnlyOnAnExplicitRequest() {
        var first = new Worker();
        var cleanup = new MetadataOrphanCleanupWorker();
        when(context.getBean("first")).thenReturn(first);
        when(context.getBean("second")).thenReturn(cleanup);
        when(catalogue.order(eq("legacy"), anyList())).thenAnswer(call -> call.getArgument(1));
        when(catalogue.isEffectivelyEnabled("legacy", "EXAMPLE")).thenReturn(true);
        when(configuration.canSchedule(network, "legacy", action)).thenReturn(true);
        when(tasks.submitWorkers(anyList())).thenReturn(new TaskSubmission("plan", true, List.of(),
                List.of(), null));

        executor.submitAllActions(network);
        verify(tasks).submitWorkers(List.of());
        executor.submitAction("EXAMPLE", false, network);
        verify(tasks).submitWorkers(List.of(first, cleanup));
    }

    @Test void preparesEveryStepBeforePublishingTheWholePlan() {
        Worker first = new Worker();
        Worker second = new Worker();
        when(context.getBean("first")).thenReturn(first);
        when(context.getBean("second")).thenReturn(second);
        when(tasks.submitWorkers(anyList())).thenReturn(new TaskSubmission("plan", true, List.of("1", "2"),
                List.of(TaskManager.WorkerLaunchResult.RUNNING, TaskManager.WorkerLaunchResult.QUEUED), null));
        var submission = executor.submitAction("EXAMPLE", true, network);
        assertEquals("plan", submission.groupId());
        verify(tasks).submitWorkers(List.of(first, second));
        assertEquals("NETWORK::1", first.getRunningContext().getId());
        assertTrue(second.isIncremental());
    }

    @Test void preparationFailureNeverPublishesTheFirstWorker() {
        when(context.getBean("first")).thenReturn(new Worker());
        when(context.getBean("second")).thenThrow(new IllegalStateException("invalid second bean"));
        assertThrows(IllegalStateException.class, () -> executor.executeAction("EXAMPLE", false, network));
        verify(tasks, never()).submitWorkers(anyList());
    }

    @Test void queueRejectionReachesLegacyVoidCallers() {
        when(context.getBean(anyString())).thenAnswer(call -> new Worker());
        when(tasks.submitWorkers(anyList())).thenReturn(new TaskSubmission("plan", false, List.of(), List.of(), "TASK_QUEUE_FULL"));
        var failure = assertThrows(TaskSubmissionRejectedException.class,
                () -> executor.executeAction("EXAMPLE", false, network));
        assertEquals("TASK_QUEUE_FULL", failure.getReason());
    }

    @Test void cancellingNetworkUsesOneCombinedCoordinatorOperation() {
        executor.killAndUnqueueActions(network);
        verify(tasks).cancelAllByRunningContextID("NETWORK::1");
        verify(tasks, never()).clearQueueByRunningContextID(anyString());
    }

    private static class Worker extends BaseWorker<NetworkRunningContext> {
        @Override public void run() { }
    }
}
