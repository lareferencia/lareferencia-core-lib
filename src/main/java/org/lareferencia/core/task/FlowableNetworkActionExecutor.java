/*
 *   Copyright (c) 2013-2025. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.task;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.flowable.WorkflowService;
import org.lareferencia.core.flowable.dto.ProcessInstanceInfo;
import org.lareferencia.core.flowable.dto.ScheduledProcessInfo;
import org.lareferencia.core.flowable.dto.WorkflowDefinitionInfo;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.worker.NetworkRunningContext;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Flowable-based implementation of INetworkActionExecutor using
 * WorkflowService.
 * <p>
 * This implementation uses Flowable BPMN processes for workflow orchestration,
 * providing process persistence, recovery, and advanced workflow capabilities.
 * </p>
 * <p>
 * Activated when: {@code workflow.engine=flowable}
 * </p>
 *
 * @author LA Referencia Team
 */
public class FlowableNetworkActionExecutor implements INetworkActionExecutor {

    private static final Logger logger = LogManager.getLogger(FlowableNetworkActionExecutor.class);

    /** Default process key when executing all actions */
    private static final String DEFAULT_ALL_ACTIONS_PROCESS = "networkProcessing";

    private final WorkflowService workflowService;
    private final NetworkRepository networkRepository;

    private final ApplicationActionCatalogService actionCatalog;
    private final NetworkActionConfigurationService networkActionConfiguration;

    public FlowableNetworkActionExecutor(WorkflowService workflowService,
            NetworkRepository networkRepository,
            ApplicationActionCatalogService actionCatalog,
            NetworkActionConfigurationService networkActionConfiguration) {
        this.workflowService = workflowService;
        this.networkRepository = networkRepository;
        this.actionCatalog = actionCatalog;
        this.networkActionConfiguration = networkActionConfiguration;
        this.workflowService.setScheduledProcessGuard(this::refreshScheduledPolicy);
    }

    @Override
    public String getEngineType() {
        return "flowable";
    }

    @Override
    public void executeAction(String actionName, boolean isIncremental, Network network) {
        logger.info("Executing action '{}' for network '{}' via Flowable",
                actionName, network.getAcronym());

        actionCatalog.requireEnabled(getEngineType(), actionName);

        // Use actionName directly as processKey (e.g., "harvesting" -> process
        // "harvesting")
        String processKey = actionName;

        Map<String, Object> variables = buildProcessVariables(network, actionName, isIncremental);
        variables.put("actionName", actionName);

        try {
            ProcessInstanceInfo instance = workflowService.submitProcess(processKey, variables);
            logger.info("Submitted process '{}' for network '{}', instance: {}",
                    processKey, network.getAcronym(),
                    instance.getProcessInstanceId() != null ? instance.getProcessInstanceId() : "queued");
        } catch (Exception e) {
            logger.error("Failed to submit process '{}' for network '{}': {}",
                    processKey, network.getAcronym(), e.getMessage(), e);
        }
    }

    @Override
    public void executeAllActions(Network network) {
        // In Flowable mode, "all actions" means running the main harvesting process
        // which includes all steps defined in the BPMN
        actionCatalog.requireEnabled(getEngineType(), DEFAULT_ALL_ACTIONS_PROCESS);
        if (!networkActionConfiguration.canExecute(network, getEngineType(), DEFAULT_ALL_ACTIONS_PROCESS)) {
            throw new ApplicationActionPolicyException("ACTION_DISABLED", "networkProcessing is disabled for this network");
        }
        logger.info("Executing all actions for network '{}' via Flowable", network.getAcronym());

        Map<String, Object> variables = buildProcessVariables(network, DEFAULT_ALL_ACTIONS_PROCESS, false);

        try {
            ProcessInstanceInfo instance = workflowService.submitProcess(DEFAULT_ALL_ACTIONS_PROCESS, variables);
            logger.info("Submitted harvesting process for network '{}', instance: {}",
                    network.getAcronym(),
                    instance.getProcessInstanceId() != null ? instance.getProcessInstanceId() : "queued");
        } catch (Exception e) {
            logger.error("Failed to submit process for network '{}': {}",
                    network.getAcronym(), e.getMessage(), e);
        }
    }

    @Override
    public void killAndUnqueueActions(Network network) {
        String laneId = buildLaneId(network);
        logger.info("Killing and unqueuing actions for network '{}' (lane: {})",
                network.getAcronym(), laneId);

        // Find and terminate running processes for this network
        for (ProcessInstanceInfo process : workflowService.getRunningProcesses()) {
            Object processLaneId = process.getVariables().get("laneId");
            if (laneId.equals(processLaneId)) {
                workflowService.terminateProcess(process.getProcessInstanceId(),
                        "Killed by killAndUnqueueActions");
            }
        }
    }

    @Override
    public void scheduleNetwork(Network network) {
        String cronExpression = network.getScheduleCronExpression();
        if (cronExpression == null || cronExpression.isEmpty()) {
            logger.debug("No cron expression for network '{}', skipping schedule", network.getAcronym());
            return;
        }

        String scheduleId = buildScheduleId(network);
        String laneId = buildLaneId(network);

        Map<String, Object> variables = buildProcessVariables(network, DEFAULT_ALL_ACTIONS_PROCESS, false);

        try {
            workflowService.scheduleProcess(scheduleId, DEFAULT_ALL_ACTIONS_PROCESS,
                    cronExpression, laneId, variables);
            logger.info("Scheduled network '{}' with cron '{}' (scheduleId: {})",
                    network.getAcronym(), cronExpression, scheduleId);
        } catch (IllegalArgumentException e) {
            logger.warn("Schedule already exists for network '{}', skipping", network.getAcronym());
        } catch (Exception e) {
            logger.error("Failed to schedule network '{}': {}", network.getAcronym(), e.getMessage(), e);
        }
    }

    @Override
    public void rescheduleNetwork(Network network) {
        String scheduleId = buildScheduleId(network);

        // Cancel existing schedule
        try {
            workflowService.cancelSchedule(scheduleId);
            logger.debug("Cancelled existing schedule for network '{}'", network.getAcronym());
        } catch (IllegalArgumentException e) {
            // No existing schedule, that's fine
        }

        // Create new schedule
        scheduleNetwork(network);
    }

    @Override
    public void scheduleAllNetworks() {
        Collection<Network> networks = networkRepository.findAll();
        logger.info("Scheduling {} networks via Flowable", networks.size());

        for (Network network : networks) {
            scheduleNetwork(network);
        }
    }

    @Override
    public List<RunningProcessInfo> listRunning() {
        List<RunningProcessInfo> result = new ArrayList<>();

        for (ProcessInstanceInfo process : workflowService.getRunningProcesses()) {
            Map<String, Object> vars = process.getVariables();

            result.add(RunningProcessInfo.builder()
                    .processId(process.getProcessInstanceId())
                    .networkAcronym((String) vars.get("networkAcronym"))
                    .actionType(process.getProcessDefinitionKey())
                    .status(workflowService.getWorkerStatus(process.getProcessInstanceId()))
                    .startTime(process.getStartTime())
                    .incremental((Boolean) vars.get("incremental"))
                    .variables(vars)
                    .engineType("flowable")
                    .build());
        }

        return result;
    }

    @Override
    public String getProcessStatus(String processId) {
        return workflowService.getWorkerStatus(processId);
    }

    @Override
    public void terminateProcess(String processId, String reason) {
        workflowService.terminateProcess(processId, reason);
    }

    @Override
    public int getQueuedCount() {
        return workflowService.getTotalQueuedCount();
    }

    @Override
    public int getRunningCount() {
        return workflowService.getRunningCount();
    }

    /**
     * Gets available actions from Flowable BPMN workflow definitions.
     * Each workflow definition is exposed as an action.
     *
     * @return list of actions derived from BPMN workflow definitions
     */
    @Override
    public List<NetworkAction> getAvailableActions() {
        List<NetworkAction> actions = new ArrayList<>();

        // Get workflow definitions from WorkflowService and convert to NetworkAction
        for (var workflowInfo : workflowService.getAvailableWorkflows()) {
            NetworkAction action = new NetworkAction();
            action.setName(workflowInfo.getWorkflowKey());
            action.setDescription(
                    workflowInfo.getName() != null ? workflowInfo.getName() : workflowInfo.getWorkflowKey());
            action.setRunOnSchedule(!action.isManualOnly());
            action.setIncremental(false);
            action.setVersion(Integer.toString(workflowInfo.getVersion()));
            action.setProcessKey(workflowInfo.getWorkflowKey());
            action.setConfigurationSchema(workflowInfo.getConfigurationSchema());
            action.setUiSchema(workflowInfo.getUiSchema());
            action.setDefaultConfiguration(workflowInfo.getDefaultConfiguration());
            actions.add(action);
        }

        return actionCatalog.order(getEngineType(), actions);
    }

    /**
     * In Flowable mode, actions come from BPMN definitions, not beans.
     * This method is a no-op for Flowable executor.
     *
     * @param actions ignored in Flowable mode
     */
    @Override
    public void setActions(List<NetworkAction> actions) {
        // In Flowable mode, actions are derived from BPMN process definitions
        // Bean-configured actions are ignored
        logger.debug(
                "setActions() called on FlowableNetworkActionExecutor - actions come from BPMN definitions, ignoring bean config");
    }

    /**
     * In Flowable mode, returns empty list as properties are not used.
     *
     * @return empty list
     */
    @Override
    public List<NetworkProperty> getProperties() {
        // Flowable mode doesn't use NetworkProperty configuration
        return new ArrayList<>();
    }

    @Override
    public List<String> getRunningTasksByContext(String runningContextID) {
        List<String> result = new ArrayList<>();
        for (ProcessInstanceInfo process : workflowService.getRunningProcesses()) {
            Object laneId = process.getVariables().get("laneId");
            if (runningContextID.equals(laneId) ||
                    (laneId != null && runningContextID.contains(laneId.toString()))) {
                result.add(process.getProcessDefinitionKey() + " - " +
                        workflowService.getWorkerStatus(process.getProcessInstanceId()));
            }
        }
        return result;
    }

    @Override
    public List<String> getQueuedTasksByContext(String runningContextID) {
        List<String> result = new ArrayList<>();
        int queuedCount = workflowService.getQueuedCountForLane(runningContextID);
        if (queuedCount > 0) {
            result.add("Queued processes: " + queuedCount);
        }
        return result;
    }

    @Override
    public List<String> getScheduledTasksByContext(String runningContextID) {
        List<String> result = new ArrayList<>();
        for (ScheduledProcessInfo schedule : workflowService.listSchedules()) {
            if (runningContextID.equals(schedule.getLaneId())) {
                String nextRun = schedule.getNextExecutionTime() != null
                        ? schedule.getNextExecutionTime().toString()
                        : "N/A";
                result.add(schedule.getProcessKey() + " (next: " + nextRun + ")");
            }
        }
        return result;
    }

    // ========== Helper Methods ==========

    private Map<String, Object> buildProcessVariables(Network network, String actionKey, boolean incremental) {
        Map<String, Object> variables = new HashMap<>();
        variables.put("networkId", network.getId());
        variables.put("networkAcronym", network.getAcronym());
        variables.put("laneId", buildLaneId(network));
        variables.put("incremental", incremental);
        variables.put("actionName", actionKey);
        variables.put("actionConfiguration", networkActionConfiguration
                .effectiveConfiguration(network, getEngineType(), actionKey));
        return variables;
    }

    private void refreshScheduledPolicy(String processKey, Map<String, Object> variables) {
        actionCatalog.requireEnabled(getEngineType(), processKey);
        Object rawNetworkId = variables.get("networkId");
        if (!(rawNetworkId instanceof Number number)) {
            throw new ApplicationActionPolicyException("NETWORK_NOT_FOUND", "Scheduled process has no networkId");
        }
        Network network = networkRepository.findById(number.longValue())
                .orElseThrow(() -> new ApplicationActionPolicyException("NETWORK_NOT_FOUND",
                        "Scheduled network was not found"));
        NetworkAction descriptor = getAvailableActions().stream()
                .filter(action -> processKey.equals(action.getName())).findFirst()
                .orElseThrow(() -> new ApplicationActionPolicyException("ACTION_NOT_FOUND",
                        "Action was not discovered"));
        if (!networkActionConfiguration.canSchedule(network, getEngineType(), descriptor)) {
            throw new ApplicationActionPolicyException("ACTION_DISABLED",
                    "Action is disabled for this network schedule");
        }
        variables.put("actionName", processKey);
        variables.put("actionConfiguration", networkActionConfiguration
                .effectiveConfiguration(network, getEngineType(), processKey));
    }

    private String buildLaneId(Network network) {
        return NetworkRunningContext.buildID(network);
    }

    private String buildScheduleId(Network network) {
        return "schedule-network-" + network.getId();
    }
}
