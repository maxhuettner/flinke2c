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

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Placement before chaining ({@link ClusterOptions#PLACEMENT_CHAIN_COLOCATED}): the operators of the StreamGraph are placed
 * one by one (as with chaining off), then the JobGraph is generated with chaining on, but an operator is only chained to
 * its input when both run on the same node. Every operator stays a unit of the placement, and operators that share a
 * node run as one task without serialization between them (as NES fuses the operators of a worker into pipelines).
 *
 * <p>The placement is kept per job: {@link #mayChain} is asked by the JobGraph generator, {@link #recordJobVertex} records
 * the node of every JobVertex it creates (all operators of a chain are on the same node), and the ExecutionGraph gets the
 * nodes of its JobVertices from {@link #vertexPlacement} ({@link PrecomputedExecutionGraphPlacement}).
 */
public final class StreamGraphPlacement {
    private static final Logger LOG = LoggerFactory.getLogger(StreamGraphPlacement.class);

    private static final Map<JobID, Map<Integer, String>> NODE_OF_OPERATOR = new ConcurrentHashMap<>();
    private static final Map<JobID, Map<JobVertexID, String>> NODE_OF_VERTEX = new ConcurrentHashMap<>();

    private StreamGraphPlacement() {}

    /**
     * Places the operators of the StreamGraph and turns chaining on, if the configuration asks for placement before
     * chaining with a placement method that supports it; otherwise does nothing.
     */
    public static void placeBeforeChaining(StreamGraph streamGraph, Configuration configuration) {
        if (!configuration.get(ClusterOptions.PLACEMENT_CHAIN_COLOCATED)) {
            return;
        }
        ClusterOptions.PlacementMethod method = configuration.get(ClusterOptions.PLACEMENT_METHOD);
        List<Integer> ids = streamGraph.getStreamNodes().stream()
                .map(StreamNode::getId)
                .sorted()
                .collect(Collectors.toList());
        Map<Integer, String> names = new HashMap<>();
        Map<Integer, String> descriptions = new HashMap<>();
        Map<Integer, List<Integer>> inputs = new HashMap<>();
        Map<Integer, List<Integer>> consumers = new HashMap<>();
        for (Integer id : ids) {
            StreamNode node = streamGraph.getStreamNode(id);
            names.put(id, node.getOperatorName());
            descriptions.put(id, node.getOperatorDescription() == null ? "" : node.getOperatorDescription());
            List<Integer> in = new ArrayList<>();
            for (StreamEdge e : node.getInEdges()) {
                if (!in.contains(e.getSourceId())) in.add(e.getSourceId());
            }
            List<Integer> out = new ArrayList<>();
            for (StreamEdge e : node.getOutEdges()) {
                if (!out.contains(e.getTargetId())) out.add(e.getTargetId());
            }
            inputs.put(id, in);
            consumers.put(id, out);
        }
        Map<Integer, String> placement;
        switch (method) {
            case TOP_DOWN:
            case BOTTOM_UP:
            case HYBRID:
                String graphMlPath = configuration.getString("topology.graphml.path", "/topology.graphml");
                placement = new TopDownBottomUpExecutionGraphPlacement(method, graphMlPath)
                        .place(ids, names, descriptions, inputs, consumers);
                break;
            case CAPSYS:
                CapsysExecutionGraphPlacement.PlacementConfig config = CapsysExecutionGraphPlacement.readPlacements(
                        configuration.get(ClusterOptions.CAPSYS_SCHEDULER_CFG_PATH));
                placement = new HashMap<>();
                for (Integer id : ids) {
                    String address = CapsysExecutionGraphPlacement.findTaskManagerAddress(names.get(id), config);
                    if (address == null) {
                        throw new IllegalStateException("No placement for operator '" + names.get(id)
                                + "' in " + configuration.get(ClusterOptions.CAPSYS_SCHEDULER_CFG_PATH)
                                + " (placement before chaining needs every operator)");
                    }
                    placement.put(id, address);
                }
                break;
            default:
                LOG.warn("{} is set, but placement method {} does not place operators: ignored",
                        ClusterOptions.PLACEMENT_CHAIN_COLOCATED.key(), method);
                return;
        }
        streamGraph.getJobConfiguration().set(PipelineOptions.OPERATOR_CHAINING, true);
        NODE_OF_OPERATOR.put(streamGraph.getJobID(), placement);
        NODE_OF_VERTEX.put(streamGraph.getJobID(), new ConcurrentHashMap<>());
        LOG.info("{} placement before chaining: {}", method, ids.stream()
                .sorted(Comparator.comparing(placement::get))
                .map(id -> names.get(id) + " -> " + placement.get(id))
                .collect(Collectors.joining("; ")));
    }

    /** May the operator {@code downstream} be chained to its input {@code upstream}: only on the same node. */
    public static boolean mayChain(StreamGraph streamGraph, int upstream, int downstream) {
        Map<Integer, String> placement = NODE_OF_OPERATOR.get(streamGraph.getJobID());
        if (placement == null) {
            return true;
        }
        String a = placement.get(upstream);
        String b = placement.get(downstream);
        return a != null && a.equals(b);
    }

    /** The JobGraph generator created the JobVertex of the chain that starts with the operator {@code startNodeId}. */
    public static void recordJobVertex(StreamGraph streamGraph, int startNodeId, JobVertexID vertexId) {
        Map<Integer, String> placement = NODE_OF_OPERATOR.get(streamGraph.getJobID());
        if (placement == null || placement.get(startNodeId) == null) {
            return;
        }
        NODE_OF_VERTEX.get(streamGraph.getJobID()).put(vertexId, placement.get(startNodeId));
    }

    /** The node of every JobVertex of the job, or null if the job was not placed before chaining. */
    public static Map<JobVertexID, String> vertexPlacement(JobID jobId) {
        return NODE_OF_VERTEX.get(jobId);
    }
}
