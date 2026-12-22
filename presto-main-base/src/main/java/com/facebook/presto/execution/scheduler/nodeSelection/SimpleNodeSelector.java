/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.facebook.presto.execution.scheduler.nodeSelection;

import com.facebook.airlift.log.Logger;
import com.facebook.presto.execution.NodeTaskMap;
import com.facebook.presto.execution.RemoteTask;
import com.facebook.presto.execution.TaskStatus;
import com.facebook.presto.execution.scheduler.BoundedWorkerSlots;
import com.facebook.presto.execution.scheduler.BucketNodeMap;
import com.facebook.presto.execution.scheduler.DeterministicBoundedAssignment;
import com.facebook.presto.execution.scheduler.InternalNodeInfo;
import com.facebook.presto.execution.scheduler.NodeAssignmentStats;
import com.facebook.presto.execution.scheduler.NodeMap;
import com.facebook.presto.execution.scheduler.SplitPlacementResult;
import com.facebook.presto.metadata.InternalNode;
import com.facebook.presto.metadata.InternalNodeManager;
import com.facebook.presto.metadata.Split;
import com.facebook.presto.spi.NodeProvider;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.SplitContext;
import com.facebook.presto.spi.SplitWeight;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToLongFunction;

import static com.facebook.presto.execution.scheduler.NodeScheduler.calculateLowWatermark;
import static com.facebook.presto.execution.scheduler.NodeScheduler.canAssignSplitBasedOnWeight;
import static com.facebook.presto.execution.scheduler.NodeScheduler.randomizedNodes;
import static com.facebook.presto.execution.scheduler.NodeScheduler.selectDistributionNodes;
import static com.facebook.presto.execution.scheduler.NodeScheduler.selectExactNodes;
import static com.facebook.presto.execution.scheduler.NodeScheduler.selectNodes;
import static com.facebook.presto.execution.scheduler.NodeScheduler.toWhenHasSplitQueueSpaceFuture;
import static com.facebook.presto.metadata.InternalNode.NodeStatus.DEAD;
import static com.facebook.presto.spi.StandardErrorCode.NODE_SELECTION_NOT_SUPPORTED;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.spi.StandardErrorCode.NO_NODES_AVAILABLE;
import static com.facebook.presto.spi.schedule.NodeSelectionStrategy.HARD_AFFINITY;
import static com.facebook.presto.spi.schedule.NodeSelectionStrategy.NO_PREFERENCE;
import static com.facebook.presto.spi.schedule.NodeSelectionStrategy.SOFT_AFFINITY;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Sets.newHashSet;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

public class SimpleNodeSelector
        implements NodeSelector
{
    private static final Logger log = Logger.get(SimpleNodeSelector.class);

    private final InternalNodeManager nodeManager;
    private final NodeSelectionStats nodeSelectionStats;
    private final NodeTaskMap nodeTaskMap;
    private final boolean includeCoordinator;
    private final boolean scheduleSplitsBasedOnTaskLoad;
    private final AtomicReference<Supplier<NodeMap>> nodeMap;
    private final int minCandidates;
    private final long maxSplitsWeightPerNode;
    private final long maxSplitsWeightPerTask;
    private final long maxPendingSplitsWeightPerTask;
    private final int maxUnacknowledgedSplitsPerTask;
    private final int maxTasksPerStage;
    private final int maxPreferredNodes;
    private final boolean deterministicBoundedSplits;
    private final boolean preferCache;
    private final Optional<BoundedWorkerSlots> reusableSlots;
    private Map<String, InternalNode> deterministicOwners;

    public SimpleNodeSelector(
            InternalNodeManager nodeManager,
            NodeSelectionStats nodeSelectionStats,
            NodeTaskMap nodeTaskMap,
            boolean includeCoordinator,
            boolean scheduleSplitsBasedOnTaskLoad,
            Supplier<NodeMap> nodeMap,
            int minCandidates,
            long maxSplitsWeightPerNode,
            long maxSplitsWeightPerTask,
            long maxPendingSplitsWeightPerTask,
            int maxUnacknowledgedSplitsPerTask,
            int maxTasksPerStage,
            int maxPreferredNodes,
            boolean deterministicBoundedSplits,
            boolean preferCache,
            Optional<BoundedWorkerSlots> reusableSlots)
    {
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.nodeSelectionStats = requireNonNull(nodeSelectionStats, "nodeSelectionStats is null");
        this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
        this.includeCoordinator = includeCoordinator;
        this.scheduleSplitsBasedOnTaskLoad = scheduleSplitsBasedOnTaskLoad;
        this.nodeMap = new AtomicReference<>(nodeMap);
        this.minCandidates = minCandidates;
        this.maxSplitsWeightPerNode = maxSplitsWeightPerNode;
        this.maxSplitsWeightPerTask = maxSplitsWeightPerTask;
        this.maxPendingSplitsWeightPerTask = maxPendingSplitsWeightPerTask;
        this.maxUnacknowledgedSplitsPerTask = maxUnacknowledgedSplitsPerTask;
        checkArgument(maxUnacknowledgedSplitsPerTask > 0, "maxUnacknowledgedSplitsPerTask must be > 0, found: %s", maxUnacknowledgedSplitsPerTask);
        this.maxTasksPerStage = maxTasksPerStage;
        this.maxPreferredNodes = maxPreferredNodes;
        this.deterministicBoundedSplits = deterministicBoundedSplits;
        this.preferCache = preferCache;
        this.reusableSlots = requireNonNull(reusableSlots, "reusableSlots is null");
    }

    @Override
    public boolean requiresFullSplitSet()
    {
        return deterministicBoundedSplits;
    }

    @Override
    public void prepareForSplits(Set<Split> splits)
    {
        checkState(deterministicBoundedSplits && deterministicOwners == null, "Placement must be prepared exactly once per source");
        NodeMap snapshot = nodeMap.get().get();
        Map<String, InternalNode> active = activeWorkers(snapshot);
        if (active.isEmpty()) {
            throw new PrestoException(NO_NODES_AVAILABLE, "No active workers for deterministic bounded placement");
        }
        Map<String, Integer> slots = reusableSlots.map(BoundedWorkerSlots::snapshot).orElse(ImmutableMap.of());
        if (reusableSlots.isPresent() && !slots.keySet().containsAll(active.keySet())) {
            throw new PrestoException(NO_NODES_AVAILABLE, "Membership changed during bounded placement; retry with a fresh worker snapshot");
        }

        // Tokens only rank placement. Bind once to the actual discovery owner.
        Map<String, String> tokens = new HashMap<>();
        Map<String, InternalNode> candidates = new HashMap<>();
        Comparator<String> order = reusableSlots.isPresent() ? Comparator.comparingInt(slots::get) : Comparator.naturalOrder();
        active.keySet().stream().sorted(order).limit(maxTasksPerStage).forEach(id -> {
            String token = reusableSlots.isPresent() ? "slot:" + slots.get(id) : id;
            tokens.put(id, token);
            candidates.put(token, active.get(id));
        });

        Map<String, Long> weights = new HashMap<>();
        Map<String, Set<String>> preferences = new HashMap<>();
        NodeProvider provider = snapshot.getNodeProvider(maxPreferredNodes);
        for (Split split : splits) {
            if (!usesBoundedPlacement(split)) {
                continue;
            }
            String key = placementKey(split);
            long bytes = Math.max(1, split.getConnectorSplit().getSplitSizeInBytes().orElse(1));
            weights.merge(key, bytes, Math::addExact);
            if (preferCache && split.getNodeSelectionStrategy() == SOFT_AFFINITY) {
                Set<String> preferred = new HashSet<>();
                for (InternalNode node : selectExactNodes(snapshot, split.getPreferredNodes(provider), includeCoordinator)) {
                    String token = tokens.get(node.getNodeIdentifier());
                    if (token != null) {
                        preferred.add(token);
                    }
                }
                // Splits in the same group need one owner. Only favor common
                // preferences, independent of which split arrived first.
                preferences.merge(key, preferred, (left, right) -> {
                    left.retainAll(right);
                    return left;
                });
            }
        }
        Map<String, String> owners = DeterministicBoundedAssignment.assign(weights, candidates.keySet(), preferences);
        ImmutableMap.Builder<String, InternalNode> bindings = ImmutableMap.builder();
        owners.forEach((key, token) -> bindings.put(key, candidates.get(token)));
        deterministicOwners = bindings.build();
        log.info("Deterministic bounded placement: identity=%s preferCache=%s keys=%s workers=%s capacityBytes=%s fingerprint=%s",
                reusableSlots.isPresent() ? "coordinator-slot" : "node-id", preferCache,
                weights.size(), candidates.size(), DeterministicBoundedAssignment.capacity(weights.values(), candidates.size()),
                DeterministicBoundedAssignment.fingerprint(owners));
    }

    private Map<String, InternalNode> activeWorkers(NodeMap snapshot)
    {
        ImmutableMap.Builder<String, InternalNode> active = ImmutableMap.builder();
        for (InternalNode node : snapshot.getActiveNodes()) {
            if (node.getNodeStatus() != DEAD && (includeCoordinator || !node.isCoordinator())) {
                active.put(node.getNodeIdentifier(), node);
            }
        }
        return active.build();
    }

    private static boolean usesBoundedPlacement(Split split)
    {
        // Preserve hard locality, synthetic empty splits and unkeyed no-preference work.
        return split.getNodeSelectionStrategy() == SOFT_AFFINITY ||
                (split.getNodeSelectionStrategy() == NO_PREFERENCE && split.getConnectorSplit().getSplitPlacementKey().isPresent());
    }

    private static String placementKey(Split split)
    {
        String key = split.getConnectorSplit().getSplitPlacementKey()
                .orElseThrow(() -> new PrestoException(NOT_SUPPORTED,
                        "SOFT_AFFINITY connector must provide a stable placement key for experimental_deterministic_bounded_splits"));
        return split.getConnectorId() + ":" + key;
    }

    @Override
    public void lockDownNodes()
    {
        nodeMap.set(Suppliers.ofInstance(nodeMap.get().get()));
    }

    @Override
    public List<InternalNode> getActiveNodes()
    {
        return ImmutableList.copyOf(nodeMap.get().get().getActiveNodes());
    }

    @Override
    public List<InternalNode> getAllNodes()
    {
        return ImmutableList.copyOf(nodeMap.get().get().getAllNodes());
    }

    @Override
    public InternalNode selectCurrentNode()
    {
        // TODO: this is a hack to force scheduling on the coordinator
        return nodeManager.getCurrentNode();
    }

    @Override
    public List<InternalNode> selectRandomNodes(int limit, Set<InternalNode> excludedNodes)
    {
        return selectNodes(limit, randomizedNodes(nodeMap.get().get(), includeCoordinator, excludedNodes));
    }

    @Override
    public SplitPlacementResult computeAssignments(Set<Split> splits, List<RemoteTask> existingTasks)
    {
        checkState(!deterministicBoundedSplits || deterministicOwners != null, "Prepare the complete split set before placement");
        ListMultimap<InternalNode, Split> assignment = ArrayListMultimap.create();
        NodeMap nodeMap = this.nodeMap.get().get();
        NodeAssignmentStats assignmentStats = new NodeAssignmentStats(nodeTaskMap, nodeMap, existingTasks);

        List<InternalNode> eligibleNodes = getEligibleNodes(maxTasksPerStage, nodeMap, existingTasks);
        NodeSelection randomNodeSelection = new RandomNodeSelection(eligibleNodes, minCandidates);
        Set<InternalNode> blockedExactNodes = new HashSet<>();
        boolean splitWaitingForAnyNode = false;

        Optional<ToLongFunction<InternalNode>> taskLoadSplitWeightProvider = Optional.empty();
        if (this.scheduleSplitsBasedOnTaskLoad) {
            taskLoadSplitWeightProvider = Optional.of(createTaskLoadSplitWeightProvider(existingTasks, assignmentStats));
        }

        NodeProvider nodeProvider = nodeMap.getNodeProvider(maxPreferredNodes);
        OptionalInt preferredNodeCount = OptionalInt.empty();
        // Queue admission may happen over many calls. It must not recompute the
        // planned owner using current task load or only the remaining keys.
        Iterable<Split> orderedSplits = splits;
        Map<String, InternalNode> currentOwners = ImmutableMap.of();
        if (deterministicBoundedSplits) {
            currentOwners = activeWorkers(nodeMap);
            orderedSplits = splits.stream()
                    .sorted(Comparator.comparing(split -> usesBoundedPlacement(split) ? placementKey(split) : ""))
                    .collect(toList());
        }
        for (Split split : orderedSplits) {
            boolean pinned = deterministicBoundedSplits && usesBoundedPlacement(split);
            List<InternalNode> candidateNodes;
            switch (split.getNodeSelectionStrategy()) {
                case HARD_AFFINITY:
                    candidateNodes = selectExactNodes(nodeMap, split.getPreferredNodes(nodeProvider), includeCoordinator);
                    preferredNodeCount = OptionalInt.of(candidateNodes.size());
                    break;
                case SOFT_AFFINITY:
                case NO_PREFERENCE:
                    if (pinned) {
                        InternalNode owner = deterministicOwners.get(placementKey(split));
                        checkState(owner != null, "Split was not present in the prepared placement");
                        InternalNode worker = currentOwners.get(owner.getNodeIdentifier());
                        if (worker == null || !worker.getInternalUri().equals(owner.getInternalUri())) {
                            throw new PrestoException(NO_NODES_AVAILABLE,
                                    "Deterministic placement owner changed or disappeared: " + owner.getNodeIdentifier() + "; retry the query to recompute placement");
                        }
                        candidateNodes = ImmutableList.of(worker);
                        // A pinned destination is not automatically cacheable.
                        boolean preferred = split.getNodeSelectionStrategy() == SOFT_AFFINITY &&
                                selectExactNodes(nodeMap, split.getPreferredNodes(nodeProvider), includeCoordinator).contains(worker);
                        preferredNodeCount = OptionalInt.of(preferred ? 1 : 0);
                        break;
                    }
                    if (split.getNodeSelectionStrategy() == NO_PREFERENCE) {
                        candidateNodes = randomNodeSelection.pickNodes(split);
                        preferredNodeCount = OptionalInt.empty();
                        break;
                    }
                    candidateNodes = selectExactNodes(nodeMap, split.getPreferredNodes(nodeProvider), includeCoordinator);
                    preferredNodeCount = OptionalInt.of(candidateNodes.size());
                    candidateNodes = ImmutableList.<InternalNode>builder()
                            .addAll(candidateNodes)
                            .addAll(randomNodeSelection.pickNodes(split))
                            .build();
                    break;
                default:
                    throw new PrestoException(NODE_SELECTION_NOT_SUPPORTED, format("Unsupported node selection strategy %s", split.getNodeSelectionStrategy()));
            }

            if (candidateNodes.isEmpty()) {
                log.debug("No nodes available to schedule %s. Available nodes %s", split, nodeMap.getActiveNodes());
                throw new PrestoException(NO_NODES_AVAILABLE, "No nodes available to run query");
            }

            SplitWeight splitWeight = split.getSplitWeight();
            Optional<InternalNodeInfo> chosenNodeInfo = Optional.empty();

            if (taskLoadSplitWeightProvider.isPresent()) {
                chosenNodeInfo = chooseLeastBusyNode(splitWeight, candidateNodes, taskLoadSplitWeightProvider.get(), preferredNodeCount, maxSplitsWeightPerTask, assignmentStats);
            }
            else {
                chosenNodeInfo = chooseLeastBusyNode(splitWeight, candidateNodes, assignmentStats::getTotalSplitsWeight, preferredNodeCount, maxSplitsWeightPerNode, assignmentStats);
                if (!chosenNodeInfo.isPresent()) {
                    chosenNodeInfo = chooseLeastBusyNode(splitWeight, candidateNodes, assignmentStats::getQueuedSplitsWeightForStage, preferredNodeCount, maxPendingSplitsWeightPerTask, assignmentStats);
                }
            }

            if (chosenNodeInfo.isPresent()) {
                split = new Split(
                        split.getConnectorId(),
                        split.getTransactionHandle(),
                        split.getConnectorSplit(),
                        split.getLifespan(),
                        new SplitContext(chosenNodeInfo.get().isCacheable()));

                InternalNode chosenNode = chosenNodeInfo.get().getInternalNode();
                assignment.put(chosenNode, split);
                assignmentStats.addAssignedSplit(chosenNode, splitWeight);
            }
            else {
                if (split.getNodeSelectionStrategy() != HARD_AFFINITY && !pinned) {
                    splitWaitingForAnyNode = true;
                }
                // Exact node set won't matter, if a split is waiting for any node
                else if (!splitWaitingForAnyNode) {
                    blockedExactNodes.addAll(candidateNodes);
                }
            }
        }

        ListenableFuture<?> blocked;
        if (splitWaitingForAnyNode) {
            blocked = toWhenHasSplitQueueSpaceFuture(existingTasks, calculateLowWatermark(maxPendingSplitsWeightPerTask));
        }
        else {
            blocked = toWhenHasSplitQueueSpaceFuture(blockedExactNodes, existingTasks, calculateLowWatermark(maxPendingSplitsWeightPerTask));
        }
        return new SplitPlacementResult(blocked, assignment);
    }

    @Override
    public SplitPlacementResult computeAssignments(Set<Split> splits, List<RemoteTask> existingTasks, BucketNodeMap bucketNodeMap)
    {
        checkArgument(!deterministicBoundedSplits, "Deterministic bounded placement does not support bucketed execution");
        return selectDistributionNodes(nodeMap.get().get(), nodeTaskMap, maxSplitsWeightPerNode, maxPendingSplitsWeightPerTask, maxUnacknowledgedSplitsPerTask, splits, existingTasks, bucketNodeMap, nodeSelectionStats);
    }

    private ToLongFunction<InternalNode> createTaskLoadSplitWeightProvider(List<RemoteTask> existingTasks, NodeAssignmentStats assignmentStats)
    {
        // Create a map from nodeId to RemoteTask for efficient lookup
        Map<String, RemoteTask> tasksByNodeId = new HashMap<>();
        for (RemoteTask task : existingTasks) {
            tasksByNodeId.put(task.getNodeId(), task);
        }

        return node -> {
            RemoteTask remoteTask = tasksByNodeId.get(node.getNodeIdentifier());
            if (remoteTask == null) {
                // No task for this node, return only the queued splits weight for the stage
                return assignmentStats.getQueuedSplitsWeightForStage(node);
            }

            TaskStatus taskStatus = remoteTask.getTaskStatus();
            return taskStatus.getRunningPartitionedSplitsWeight() + assignmentStats.getQueuedSplitsWeightForStage(node);
        };
    }

    protected Optional<InternalNodeInfo> chooseLeastBusyNode(SplitWeight splitWeight, List<InternalNode> candidateNodes, ToLongFunction<InternalNode> splitWeightProvider, OptionalInt preferredNodeCount, long maxSplitsWeight, NodeAssignmentStats assignmentStats)
    {
        long minWeight = Long.MAX_VALUE;
        InternalNode chosenNode = null;
        for (int i = 0; i < candidateNodes.size(); i++) {
            InternalNode node = candidateNodes.get(i);
            if (node.getNodeStatus() == DEAD) {
                // Node is down. Do not schedule split. Skip it.
                if (preferredNodeCount.isPresent() && i < preferredNodeCount.getAsInt()) {
                    nodeSelectionStats.incrementPreferredNonAliveNodeSkippedCount();
                }
                continue;
            }

            if (assignmentStats.getUnacknowledgedSplitCountForStage(node) >= maxUnacknowledgedSplitsPerTask) {
                continue;
            }
            long currentWeight = splitWeightProvider.applyAsLong(node);
            boolean canAssignToNode = canAssignSplitBasedOnWeight(currentWeight, maxSplitsWeight, splitWeight);

            // choose the preferred node first as long as they're not busy
            if (preferredNodeCount.isPresent() && i < preferredNodeCount.getAsInt() && canAssignToNode) {
                if (i == 0) {
                    nodeSelectionStats.incrementPrimaryPreferredNodeSelectedCount();
                }
                else {
                    nodeSelectionStats.incrementNonPrimaryPreferredNodeSelectedCount();
                }
                return Optional.of(new InternalNodeInfo(node, true));
            }
            // fallback to choosing the least busy nodes
            if (canAssignToNode && currentWeight < minWeight) {
                chosenNode = node;
                minWeight = currentWeight;
            }
        }
        if (chosenNode == null) {
            return Optional.empty();
        }
        nodeSelectionStats.incrementNonPreferredNodeSelectedCount();
        return Optional.of(new InternalNodeInfo(chosenNode, false));
    }

    private List<InternalNode> getEligibleNodes(int limit, NodeMap nodeMap, List<RemoteTask> existingTasks)
    {
        List<InternalNode> existingNodes = existingTasks.stream()
                .map(remoteTask -> nodeMap.getActiveNodesByNodeId().get(remoteTask.getNodeId()))
                // nodes may sporadically disappear from the nodeMap if the announcement is delayed
                .filter(Objects::nonNull)
                .collect(toList());

        int alreadySelectedNodeCount = existingNodes.size();
        int nodeCount = nodeMap.getActiveNodesByNodeId().size();

        if (alreadySelectedNodeCount < limit && alreadySelectedNodeCount < nodeCount) {
            List<InternalNode> moreNodes = selectNodes(limit - alreadySelectedNodeCount, randomizedNodes(nodeMap, includeCoordinator, newHashSet(existingNodes)));
            existingNodes.addAll(moreNodes);
        }
        verify(existingNodes.stream().allMatch(Objects::nonNull), "existingNodes list must not contain any nulls");
        return existingNodes;
    }
}
