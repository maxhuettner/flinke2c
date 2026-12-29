package org.apache.flink.runtime.scheduler.adapter;

import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.scheduler.strategy.ExecutionGraphPlacement;

import org.jgrapht.Graph;
import org.jgrapht.graph.DefaultDirectedGraph;
import org.jgrapht.graph.DefaultEdge;
import org.jgrapht.nio.Attribute;
import org.jgrapht.nio.graphml.GraphMLImporter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * An ExecutionGraphPlacement implementation that assigns pipeline operators
 * to physical compute nodes using either top-down or bottom-up BFS mapping.
 * Source and sink are auto-detected in the topology as indicator nodes.
 */
public class TopDownBottomUpExecutionGraphPlacement implements ExecutionGraphPlacement {
    private static final Logger LOG = LoggerFactory.getLogger(TopDownBottomUpExecutionGraphPlacement.class);

    /**
     * A loaded topology; per node, the nodes reachable from it along the directed edges (any number of hops); and the nodes
     * on a path from a source indicator to a sink indicator.
     */
    private static final class LoadedTopology {
        final Graph<TopologyNode, DefaultEdge> graph;
        final Map<TopologyNode, Set<TopologyNode>> reachable;
        final Set<TopologyNode> onSourceToSinkPath;
        /** Position of each node in a topological order of the data flow (Kahn, ties by id; nodes on cycles last, by id). */
        final Map<TopologyNode, Integer> topoIndex;

        LoadedTopology(Graph<TopologyNode, DefaultEdge> graph) {
            this.graph = graph;
            this.reachable = new HashMap<>();
            for (TopologyNode node : graph.vertexSet()) {
                Set<TopologyNode> seen = new HashSet<>();
                Deque<TopologyNode> queue = new ArrayDeque<>();
                queue.add(node);
                while (!queue.isEmpty()) {
                    TopologyNode current = queue.poll();
                    if (!seen.add(current)) continue;
                    for (DefaultEdge e : graph.outgoingEdgesOf(current)) {
                        queue.add(graph.getEdgeTarget(e));
                    }
                }
                reachable.put(node, seen);
            }
            // Every operator must be on a node that data from
            // a source indicator can reach and that can send to a sink indicator (with one source indicator, as in all our
            // topologies, these are exactly the nodes reachable from the sources). Without it, top-down could place an operator
            // on a branch that the sources cannot reach, leaving no node for the operators that feed it.
            this.onSourceToSinkPath = new HashSet<>();
            for (TopologyNode node : graph.vertexSet()) {
                boolean fromSource = graph.vertexSet().stream()
                        .anyMatch(n -> n instanceof SourceNode && reachable.get(n).contains(node));
                boolean toSink = reachable.get(node).stream().anyMatch(n -> n instanceof SinkNode);
                if (fromSource && toSink) {
                    onSourceToSinkPath.add(node);
                }
            }
            this.topoIndex = new HashMap<>();
            Map<TopologyNode, Integer> inDegree = new HashMap<>();
            PriorityQueue<TopologyNode> ready = new PriorityQueue<>(Comparator.comparing(TopologyNode::getId));
            for (TopologyNode node : graph.vertexSet()) {
                inDegree.put(node, graph.inDegreeOf(node));
                if (graph.inDegreeOf(node) == 0) ready.add(node);
            }
            while (!ready.isEmpty()) {
                TopologyNode node = ready.poll();
                topoIndex.put(node, topoIndex.size());
                for (DefaultEdge e : graph.outgoingEdgesOf(node)) {
                    TopologyNode next = graph.getEdgeTarget(e);
                    if (inDegree.merge(next, -1, Integer::sum) == 0) ready.add(next);
                }
            }
            graph.vertexSet().stream()
                    .filter(n -> !topoIndex.containsKey(n))
                    .sorted(Comparator.comparing(TopologyNode::getId))
                    .forEach(n -> topoIndex.put(n, topoIndex.size()));
        }
    }

    // A placement object is created per job; the topology and its reachability sets are computed once per topology file
    // (path and modification time), not per query.
    private static final Map<String, LoadedTopology> TOPOLOGY_CACHE = new java.util.concurrent.ConcurrentHashMap<>();

    private final Graph<TopologyNode, DefaultEdge> processingTopology;
    private final Map<TopologyNode, Set<TopologyNode>> reachable;
    private final Set<TopologyNode> onSourceToSinkPath;
    private final Map<TopologyNode, Integer> topoIndex;
    private final ClusterOptions.PlacementMethod placementMethod;

    public TopDownBottomUpExecutionGraphPlacement(ClusterOptions.PlacementMethod placementMethod, String graphMlPath) {
        this.placementMethod = placementMethod;
        LoadedTopology topology = TOPOLOGY_CACHE.computeIfAbsent(
                topologyCacheKey(graphMlPath), ignored -> new LoadedTopology(loadTopologyFromGraphML(graphMlPath)));
        this.processingTopology = topology.graph;
        this.reachable = topology.reachable;
        this.onSourceToSinkPath = topology.onSourceToSinkPath;
        this.topoIndex = topology.topoIndex;
    }

    private static String topologyCacheKey(String graphMlPath) {
        try {
            Path filePath = Paths.get(graphMlPath);
            if (Files.exists(filePath)) {
                return graphMlPath + "@" + Files.getLastModifiedTime(filePath).toMillis();
            }
        } catch (IOException | InvalidPathException e) {
            LOG.debug("Cannot read the modification time of '{}'", graphMlPath, e);
        }
        return graphMlPath;
    }

    private Graph<TopologyNode, DefaultEdge> loadTopologyFromGraphML(String path) {
        if (path == null || path.trim().isEmpty()) {
            throw new IllegalArgumentException("GraphML path must be provided");
        }

        Graph<String, DefaultEdge> rawGraph = new DefaultDirectedGraph<>(DefaultEdge.class);
        Map<String, Map<String, Attribute>> vertexAttributes = new HashMap<>();
        GraphMLImporter<String, DefaultEdge> importer = new GraphMLImporter<>();
        importer.setVertexFactory(id -> id);
        importer.addVertexWithAttributesConsumer((vertex, attributes) -> {
            Map<String, Attribute> attributeCopy = new HashMap<>();
            if (attributes != null) {
                attributeCopy.putAll(attributes);
            }
            vertexAttributes.put(vertex, attributeCopy);
        });
        importer.addVertexAttributeConsumer((pair, attribute) -> {
            String vertexId = pair.getFirst();
            String attrKey = pair.getSecond();
            vertexAttributes
                    .computeIfAbsent(vertexId, ignored -> new HashMap<>())
                    .put(attrKey, attribute);
        });

        try (InputStream stream = openGraphMlStream(path);
                InputStreamReader reader = new InputStreamReader(stream, StandardCharsets.UTF_8)) {
            importer.importGraph(rawGraph, reader);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load topology GraphML from " + path, e);
        }

        Graph<TopologyNode, DefaultEdge> graph = new DefaultDirectedGraph<>(DefaultEdge.class);
        Map<String, TopologyNode> nodeMapping = new HashMap<>();

        for (String vertexId : rawGraph.vertexSet()) {
            Map<String, Attribute> attributes = vertexAttributes.getOrDefault(vertexId, Collections.emptyMap());
            TopologyNode node = createTopologyNode(vertexId, attributes);
            graph.addVertex(node);
            nodeMapping.put(vertexId, node);
        }

        for (DefaultEdge edge : rawGraph.edgeSet()) {
            TopologyNode source = nodeMapping.get(rawGraph.getEdgeSource(edge));
            TopologyNode target = nodeMapping.get(rawGraph.getEdgeTarget(edge));
            graph.addEdge(source, target);
        }

        return graph;
    }

    private TopologyNode createTopologyNode(String vertexId, Map<String, Attribute> attributes) {
        String type = readAttribute(attributes, "type");
        if (type == null) {
            throw new IllegalArgumentException("Missing 'type' attribute for vertex " + vertexId);
        }

        String nodeId = Optional.ofNullable(readAttribute(attributes, "id")).filter(s -> !s.isEmpty()).orElse(vertexId);
        String normalizedType = type.trim().toLowerCase(Locale.ROOT);

        switch (normalizedType) {
            case "source":
                // Optional: the streams (source tables) that enter the topology at this indicator, comma-separated. An
                // indicator without it takes every stream that no other indicator lists.
                Set<String> streams = new HashSet<>();
                String streamList = readAttribute(attributes, "streams");
                if (streamList != null) {
                    for (String stream : streamList.split(",")) {
                        if (!stream.trim().isEmpty()) streams.add(stream.trim().toLowerCase(Locale.ROOT));
                    }
                }
                return new SourceNode(nodeId, streams);
            case "sink":
                return new SinkNode(nodeId);
            case "compute":
            case "compute_node":
            case "node":
                double computeCapability = parseDouble(firstNonEmpty(
                        readAttribute(attributes, "computeCapability"),
                        readAttribute(attributes, "compute_capability")), 1.0);
                double memoryCapability = parseDouble(firstNonEmpty(
                        readAttribute(attributes, "memoryCapability"),
                        readAttribute(attributes, "memory_capability")), 1.0);
                int slots = parseInt(firstNonEmpty(
                        readAttribute(attributes, "slots"),
                        readAttribute(attributes, "numSlots"),
                        readAttribute(attributes, "num_slots")), 1);
                return new ComputeNode(nodeId, computeCapability, memoryCapability, slots);
            default:
                throw new IllegalArgumentException(
                        "Unsupported topology node type '" + type + "' for vertex " + vertexId);
        }
    }

    private String readAttribute(Map<String, Attribute> attributes, String key) {
        if (attributes == null || attributes.isEmpty()) {
            return null;
        }
        Attribute attribute = attributes.get(key);
        if (attribute == null) {
            attribute = attributes.get(key.toLowerCase(Locale.ROOT));
        }
        if (attribute == null) {
            for (Map.Entry<String, Attribute> entry : attributes.entrySet()) {
                if (key.equalsIgnoreCase(entry.getKey())) {
                    attribute = entry.getValue();
                    break;
                }
            }
        }
        if (attribute == null) {
            return null;
        }
        return attribute.getValue();
    }

    private String firstNonEmpty(String... values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            if (value != null && !value.trim().isEmpty()) {
                return value;
            }
        }
        return null;
    }

    private double parseDouble(String value, double defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid double value '" + value + "' in GraphML", e);
        }
    }

    private int parseInt(String value, int defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer value '" + value + "' in GraphML", e);
        }
    }

    private InputStream openGraphMlStream(String graphMlPath) throws IOException {
        try {
            Path filePath = Paths.get(graphMlPath);
            if (Files.exists(filePath)) {
                return Files.newInputStream(filePath);
            }
        } catch (InvalidPathException e) {
            LOG.debug("Provided GraphML path '{}' is not a file path", graphMlPath, e);
        }

        InputStream resource = TopDownBottomUpExecutionGraphPlacement.class
                .getClassLoader()
                .getResourceAsStream(graphMlPath);
        if (resource != null) {
            return resource;
        }

        throw new IOException("Topology GraphML not found at " + graphMlPath);
    }

    @Override
    public void assignPlacement(ExecutionGraph executionGraph) {
        // A query can have several sources (e.g. both inputs of a join) and several sinks: collect all of them.
        List<JobVertexID> srcIds = new ArrayList<>();
        List<JobVertexID> sinkIds = new ArrayList<>();
        Map<JobVertexID, Set<JobVertexID>> dependencies = new HashMap<>();
        Map<JobVertexID, Set<JobVertexID>> reverseDependencies = new HashMap<>();

        for (ExecutionJobVertex ejv : executionGraph.getVerticesTopologically()) {
            JobVertex jobVertex = ejv.getJobVertex();
            JobVertexID id = jobVertex.getID();

            if (jobVertex.getInputs().isEmpty()) {
                srcIds.add(id);
            } else if (jobVertex.getProducedDataSets().isEmpty()) {
                sinkIds.add(id);
            }

            dependencies.put(id, new HashSet<>());
            reverseDependencies.put(id, new HashSet<>());

            for (JobEdge input : jobVertex.getInputs()) {
                JobVertex sourceVertex = input.getSource().getProducer();
                dependencies.get(id).add(sourceVertex.getID());
                reverseDependencies.get(sourceVertex.getID()).add(id);
            }
        }

        if (srcIds.isEmpty() || sinkIds.isEmpty()) {
            throw new IllegalStateException("Could not detect source or sink in ExecutionGraph");
        }

        // BFS from all sources at once, so that every operator (also those only reachable from a second source) is placed.
        List<JobVertexID> opOrder = new ArrayList<>();
        Set<JobVertexID> opVisited = new HashSet<>();
        Deque<JobVertexID> opQueue = new ArrayDeque<>(srcIds);

        while (!opQueue.isEmpty()) {
            JobVertexID current = opQueue.poll();
            if (!opVisited.add(current)) continue;

            if (!srcIds.contains(current) && !sinkIds.contains(current)) {
                opOrder.add(current);
            }

            for (JobVertexID dep : reverseDependencies.get(current)) {
                if (!opVisited.contains(dep)) {
                    opQueue.add(dep);
                }
            }
        }

        List<JobVertexID> finalOpOrder = new ArrayList<>(srcIds);
        finalOpOrder.addAll(opOrder);
        finalOpOrder.addAll(sinkIds);

        // Each source is pinned to the compute node its stream enters at, as NES pins its sources to their workers: the
        // generator sends to that node, so the raw stream does not travel to a source placed far away over one connection.
        // A source goes to the indicator whose "streams" attribute names its table (vertex "Source: <table>[<n>]"), else to
        // the indicator without "streams"; with several such indicators or none, it is placed like every other operator.
        List<SourceNode> indicators = processingTopology.vertexSet().stream()
                .filter(SourceNode.class::isInstance)
                .map(n -> (SourceNode) n)
                .sorted(Comparator.comparing(TopologyNode::getId))
                .collect(Collectors.toList());
        List<SourceNode> catchAll = indicators.stream().filter(i -> i.streams.isEmpty()).collect(Collectors.toList());
        Map<JobVertexID, ComputeNode> pinned = new LinkedHashMap<>();
        for (JobVertexID srcId : srcIds) {
            String name = executionGraph.getJobVertex(srcId).getName().toLowerCase(Locale.ROOT);
            SourceNode indicator = indicators.stream()
                    .filter(i -> i.streams.stream()
                            .anyMatch(stream -> name.matches(".*\\b" + java.util.regex.Pattern.quote(stream) + "\\b.*")))
                    .findFirst()
                    .orElse(catchAll.size() == 1 ? catchAll.get(0) : null);
            if (indicator == null) continue;
            ComputeNode node = processingTopology.outgoingEdgesOf(indicator).stream()
                    .map(processingTopology::getEdgeTarget)
                    .filter(ComputeNode.class::isInstance)
                    .map(n -> (ComputeNode) n)
                    .min(Comparator.comparing(TopologyNode::getId))
                    .orElseThrow(() -> new IllegalStateException(
                            "Source indicator " + indicator.getId() + " has no compute node to attach to"));
            pinned.put(srcId, node);
        }
        finalOpOrder.removeAll(pinned.keySet());

        // Topology BFS from all sink indicators (TOP_DOWN, against the data flow) or all source indicators (BOTTOM_UP, along
        // it), level by level. Within a level, top-down takes the most downstream node first and bottom-up the most upstream
        // one (topological order of the data flow, ties by id): e.g. of two cloud nodes N1 -> N2 that both feed the sink,
        // top-down fills N2 first, so that N1 can still send to it.
        boolean topDown = placementMethod == ClusterOptions.PlacementMethod.TOP_DOWN;
        Class<? extends TopologyNode> startType = topDown ? SinkNode.class : SourceNode.class;
        Comparator<TopologyNode> withinLevel = Comparator.comparing(topoIndex::get);
        if (topDown) withinLevel = withinLevel.reversed();
        List<TopologyNode> level = processingTopology.vertexSet().stream()
                .filter(startType::isInstance)
                .sorted(withinLevel)
                .collect(Collectors.toList());
        if (level.isEmpty()) {
            throw new NoSuchElementException("No " + (topDown ? "sink" : "source") + " indicator in topology");
        }
        Set<TopologyNode> topoVisited = new HashSet<>(level);
        List<ComputeNode> bfsNodes = new ArrayList<>();
        while (!level.isEmpty()) {
            Set<TopologyNode> next = new HashSet<>();
            for (TopologyNode node : level) {
                if (node instanceof ComputeNode) bfsNodes.add((ComputeNode) node);
                Set<DefaultEdge> edges = topDown
                        ? processingTopology.incomingEdgesOf(node)
                        : processingTopology.outgoingEdgesOf(node);
                for (DefaultEdge e : edges) {
                    TopologyNode nb = topDown ? processingTopology.getEdgeSource(e) : processingTopology.getEdgeTarget(e);
                    if (topoVisited.add(nb)) next.add(nb);
                }
            }
            level = next.stream().sorted(withinLevel).collect(Collectors.toList());
        }

        if (placementMethod == ClusterOptions.PlacementMethod.TOP_DOWN) {
            Collections.reverse(finalOpOrder);
        }

        Map<ComputeNode, Integer> slots = processingTopology.vertexSet().stream()
                .filter(ComputeNode.class::isInstance)
                .map(n -> (ComputeNode) n)
                .collect(Collectors.toMap(n -> n, n -> n.numSlots));

        // reachable (computed once per topology): data can flow from a node to every node in its set.
        LOG.debug("Placement method: {}", placementMethod);
        // Topology-respecting greedy: each operator goes to the first node in BFS order that has a free slot, that lies on a
        // path from a source to a sink indicator, that the nodes of the pinned sources below it can reach, that its already
        // placed inputs can send to, and that can send to its already placed consumers.
        Map<JobVertexID, ComputeNode> placed = new HashMap<>();
        for (Map.Entry<JobVertexID, ComputeNode> pin : pinned.entrySet()) {
            ComputeNode node = pin.getValue();
            if (slots.get(node) <= 0) {
                throw new RuntimeException("No free slot on " + node.getId() + " for the pinned source " + pin.getKey());
            }
            placed.put(pin.getKey(), node);
            slots.put(node, slots.get(node) - 1);
            executionGraph.getJobVertex(pin.getKey()).getResourceProfile().setTaskManagerAddress(node.getId());
        }
        // A(o): the nodes of the pinned sources below each operator; the operator's node must be reachable from all of them.
        Map<JobVertexID, Set<ComputeNode>> sourceNodesBelow = new HashMap<>();
        for (Map.Entry<JobVertexID, ComputeNode> pin : pinned.entrySet()) {
            Deque<JobVertexID> pending = new ArrayDeque<>(List.of(pin.getKey()));
            while (!pending.isEmpty()) {
                for (JobVertexID consumer : reverseDependencies.get(pending.poll())) {
                    if (sourceNodesBelow.computeIfAbsent(consumer, k -> new HashSet<>()).add(pin.getValue())) {
                        pending.add(consumer);
                    }
                }
            }
        }
        int idx = 0;
        for (JobVertexID vertexId : finalOpOrder) {
            while (idx < bfsNodes.size() && slots.get(bfsNodes.get(idx)) <= 0) {
                idx++;
            }
            if (idx >= bfsNodes.size()) {
                throw new RuntimeException("Not enough free slots for placement");
            }
            ComputeNode target = null;
            for (int i = idx; i < bfsNodes.size() && target == null; i++) {
                ComputeNode candidate = bfsNodes.get(i);
                if (slots.get(candidate) <= 0 || !onSourceToSinkPath.contains(candidate)) continue;
                boolean fits = sourceNodesBelow.getOrDefault(vertexId, Collections.emptySet()).stream()
                                .allMatch(sourceNode -> reachable.get(sourceNode).contains(candidate))
                        && dependencies.get(vertexId).stream()
                                .filter(placed::containsKey)
                                .allMatch(input -> reachable.get(placed.get(input)).contains(candidate))
                        && reverseDependencies.get(vertexId).stream()
                                .filter(placed::containsKey)
                                .allMatch(consumer -> reachable.get(candidate).contains(placed.get(consumer)));
                if (fits) target = candidate;
            }
            if (target == null) {
                throw new RuntimeException(
                        "No node with a free slot can receive the inputs of and send to the consumers of operator " + vertexId);
            }
            placed.put(vertexId, target);
            slots.put(target, slots.get(target) - 1);
            executionGraph.getJobVertex(vertexId)
                    .getResourceProfile()
                    .setTaskManagerAddress(target.getId());
            LOG.debug("Assigned operator {} to compute node {}", vertexId, target.getId());
        }
        LOG.info(
                "{} placement: {}",
                placementMethod,
                placed.entrySet().stream()
                        .map(e -> executionGraph.getJobVertex(e.getKey()).getName() + " -> " + e.getValue().getId()
                                + (pinned.containsKey(e.getKey()) ? " (pinned)" : ""))
                        .collect(Collectors.joining("; ")));
    }

    private abstract static class TopologyNode {
        private final String id;

        protected TopologyNode(String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }
    }

    private static class SourceNode extends TopologyNode {
        final Set<String> streams;

        public SourceNode(String id, Set<String> streams) {
            super(id);
            this.streams = streams;
        }
    }

    private static class SinkNode extends TopologyNode {
        public SinkNode(String id) {
            super(id);
        }
    }

    private static class ComputeNode extends TopologyNode {
        final double computeCapability;
        final double memoryCapability;
        final int numSlots;

        public ComputeNode(String id, double compCap, double memCap, int slots) {
            super(id);
            this.computeCapability = compCap;
            this.memoryCapability = memCap;
            this.numSlots = slots;
        }
    }
}