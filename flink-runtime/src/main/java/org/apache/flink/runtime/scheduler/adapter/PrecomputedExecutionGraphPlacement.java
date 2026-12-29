/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.scheduler.adapter;

import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.scheduler.strategy.ExecutionGraphPlacement;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/** Applies the node of every JobVertex decided before chaining ({@link StreamGraphPlacement}). */
public class PrecomputedExecutionGraphPlacement implements ExecutionGraphPlacement {
    private static final Logger LOG = LoggerFactory.getLogger(PrecomputedExecutionGraphPlacement.class);

    private final Map<JobVertexID, String> placement;

    public PrecomputedExecutionGraphPlacement(Map<JobVertexID, String> placement) {
        this.placement = placement;
    }

    @Override
    public void assignPlacement(ExecutionGraph executionGraph) {
        for (ExecutionJobVertex ejv : executionGraph.getVerticesTopologically()) {
            String address = placement.get(ejv.getJobVertexId());
            if (address == null) {
                throw new IllegalStateException("No placement for " + ejv.getJobVertex().getName());
            }
            executionGraph.getJobVertex(ejv.getJobVertexId()).getResourceProfile().setTaskManagerAddress(address);
            LOG.info("Placed task '{}' on {}", ejv.getJobVertex().getName(), address);
        }
    }
}
