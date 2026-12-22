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
package com.facebook.presto.execution.scheduler;

import com.facebook.presto.metadata.InternalNode;
import com.facebook.presto.metadata.InternalNodeManager;
import com.google.common.collect.ImmutableMap;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static com.facebook.presto.metadata.InternalNode.NodeStatus.ALIVE;
import static com.facebook.presto.spi.NodeState.ACTIVE;
import static java.util.Objects.requireNonNull;

/**
 * Optional, coordinator-local placement history. A slot is a ranking token,
 * not a worker incarnation, address, task destination, or cache identity.
 * Keep only one entry per live worker, never per file, connector or query.
 */
public final class BoundedWorkerSlots
{
    private final InternalNodeManager nodeManager;
    private final boolean includeCoordinator;
    private Map<String, Integer> slots = ImmutableMap.of();

    public BoundedWorkerSlots(InternalNodeManager nodeManager, boolean includeCoordinator)
    {
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.includeCoordinator = includeCoordinator;
    }

    // Observe discovery under the same lock as reconciliation, not a selector's
    // potentially stale, capped or connector-filtered membership. A query takes
    // one immutable snapshot and never follows a replacement during admission.
    public synchronized Map<String, Integer> snapshot()
    {
        Set<String> live = new TreeSet<>();
        for (InternalNode node : nodeManager.getNodes(ACTIVE)) {
            if (node.getNodeStatus() == ALIVE && !node.isResourceManager() && (includeCoordinator || !node.isCoordinator())) {
                live.add(node.getNodeIdentifier());
            }
        }
        if (slots.keySet().equals(live)) {
            return slots;
        }

        Map<String, Integer> next = new TreeMap<>();
        TreeSet<Integer> vacated = new TreeSet<>();
        slots.forEach((id, slot) -> {
            if (live.contains(id)) {
                next.put(id, slot);
            }
            else {
                vacated.add(slot);
            }
        });
        // Prefer freshly vacated slots. Never compact survivors on shrink:
        // a worker joining after a 6 -> 5 -> 6 dip can fill the hole.
        Set<Integer> used = new HashSet<>(next.values());
        int free = 0;
        for (String id : live) {
            if (!next.containsKey(id)) {
                while (used.contains(free)) {
                    free++;
                }
                int slot = vacated.isEmpty() ? free : vacated.pollFirst();
                next.put(id, slot);
                used.add(slot);
            }
        }
        slots = ImmutableMap.copyOf(next);
        return slots;
    }
}
