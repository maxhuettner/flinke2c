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
        List<JobVertexID> ids = new ArrayList<>();
        Map<JobVertexID, String> names = new HashMap<>();
        Map<JobVertexID, String> descriptions = new HashMap<>();
        Map<JobVertexID, Set<JobVertexID>> dependencies = new HashMap<>();
        Map<JobVertexID, Set<JobVertexID>> reverseDependencies = new HashMap<>();

        for (ExecutionJobVertex ejv : executionGraph.getVerticesTopologically()) {
            JobVertex jobVertex = ejv.getJobVertex();
            JobVertexID id = jobVertex.getID();
            ids.add(id);
            names.put(id, jobVertex.getName());
            // the JobGraph generator sets the plan description ("[3]:Calc(select=[...], where=[...])") as the pretty name
            String description = jobVertex.getOperatorDescription() != null
                    ? jobVertex.getOperatorDescription()
                    : jobVertex.getOperatorPrettyName();
            descriptions.put(id, description == null ? "" : description);
            dependencies.put(id, new HashSet<>());
            reverseDependencies.put(id, new HashSet<>());

            for (JobEdge input : jobVertex.getInputs()) {
                JobVertex sourceVertex = input.getSource().getProducer();
                dependencies.get(id).add(sourceVertex.getID());
                reverseDependencies.get(sourceVertex.getID()).add(id);
            }
        }

        Map<JobVertexID, String> placed = place(ids, names, descriptions, dependencies, reverseDependencies);
        for (Map.Entry<JobVertexID, String> e : placed.entrySet()) {
            executionGraph.getJobVertex(e.getKey()).getResourceProfile().setTaskManagerAddress(e.getValue());
        }
    }

    /**
     * Places a DAG of operators (the tasks of an ExecutionGraph, or the operators of a StreamGraph before chaining) on the
     * compute nodes of the topology; returns the compute node id (the TaskManager address) of every operator.
     *
     * @param ids the operators; their order decides the order of the sources (the inputs of the operator BFS)
     * @param names the operator names ("Source: bids[1]", "Calc[3]"): a source goes to the indicator naming its table
     * @param descriptions the operator descriptions ("Calc(select=[...], where=[...])"), for HYBRID's push-down
     * @param dependencies the inputs of each operator
     * @param reverseDependencies the consumers of each operator
     */
    public <K> Map<K, String> place(
            List<K> ids,
            Map<K, String> names,
            Map<K, String> descriptions,
            Map<K, ? extends Collection<K>> dependencies,
            Map<K, ? extends Collection<K>> reverseDependencies) {
        List<K> srcIds = new ArrayList<>();
        List<K> sinkIds = new ArrayList<>();
        for (K id : ids) {
            if (dependencies.get(id).isEmpty()) {
                srcIds.add(id);
            } else if (reverseDependencies.get(id).isEmpty()) {
                sinkIds.add(id);
            }
        }
        if (srcIds.isEmpty() || sinkIds.isEmpty()) {
            throw new IllegalStateException("Could not detect source or sink in the job");
        }

        // BFS from all sources at once, so that every operator (also those only reachable from a second source) is placed.
        List<K> opOrder = new ArrayList<>();
        Set<K> opVisited = new HashSet<>();
        Deque<K> opQueue = new ArrayDeque<>(srcIds);

        while (!opQueue.isEmpty()) {
            K current = opQueue.poll();
            if (!opVisited.add(current)) continue;

            if (!srcIds.contains(current) && !sinkIds.contains(current)) {
                opOrder.add(current);
            }

            for (K dep : reverseDependencies.get(current)) {
                if (!opVisited.contains(dep)) {
                    opQueue.add(dep);
                }
            }
        }

        List<K> finalOpOrder = new ArrayList<>(srcIds);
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
        Map<K, ComputeNode> pinned = new LinkedHashMap<>();
        for (K srcId : srcIds) {
            String name = names.get(srcId).toLowerCase(Locale.ROOT);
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

        Map<K, ComputeNode> placed = new HashMap<>();
        Map<ComputeNode, Integer> slots = processingTopology.vertexSet().stream()
                .filter(ComputeNode.class::isInstance)
                .map(n -> (ComputeNode) n)
                .collect(Collectors.toMap(n -> n, n -> n.numSlots));
        LOG.debug("Placement method: {}", placementMethod);
        for (Map.Entry<K, ComputeNode> pin : pinned.entrySet()) {
            ComputeNode node = pin.getValue();
            if (slots.get(node) <= 0) {
                throw new RuntimeException("No free slot on " + node.getId() + " for the pinned source " + pin.getKey());
            }
            placed.put(pin.getKey(), node);
            slots.put(node, slots.get(node) - 1);
        }
        // A(o): the nodes of the pinned sources below each operator; the operator's node must be reachable from all of them.
        Map<K, Set<ComputeNode>> sourceNodesBelow = new HashMap<>();
        for (Map.Entry<K, ComputeNode> pin : pinned.entrySet()) {
            Deque<K> pending = new ArrayDeque<>(List.of(pin.getKey()));
            while (!pending.isEmpty()) {
                for (K consumer : reverseDependencies.get(pending.poll())) {
                    if (sourceNodesBelow.computeIfAbsent(consumer, k -> new HashSet<>()).add(pin.getValue())) {
                        pending.add(consumer);
                    }
                }
            }
        }

        switch (placementMethod) {
            case TOP_DOWN:
                Collections.reverse(finalOpOrder);
                greedy(finalOpOrder, bfsNodes(true), slots, placed, sourceNodesBelow, dependencies, reverseDependencies);
                break;
            case BOTTOM_UP:
                greedy(finalOpOrder, bfsNodes(false), slots, placed, sourceNodesBelow, dependencies, reverseDependencies);
                break;
            case HYBRID:
                // Predicate/projection push-down: the data-reducing prefix of each source branch bottom-up (from the
                // sources' nodes), then every other operator top-down.
                Set<K> pushed = pushDown(srcIds, names, descriptions, dependencies, reverseDependencies);
                List<K> down = finalOpOrder.stream().filter(pushed::contains).collect(Collectors.toList());
                List<K> rest = finalOpOrder.stream().filter(k -> !pushed.contains(k)).collect(Collectors.toList());
                Collections.reverse(rest);
                greedy(down, bfsNodes(false), slots, placed, sourceNodesBelow, dependencies, reverseDependencies);
                greedy(rest, bfsNodes(true), slots, placed, sourceNodesBelow, dependencies, reverseDependencies);
                LOG.info("HYBRID placement: pushed down {}",
                        down.stream().map(names::get).collect(Collectors.joining(", ")));
                break;
            default:
                throw new IllegalArgumentException("Not a BFS placement method: " + placementMethod);
        }
        LOG.info(
                "{} placement: {}",
                placementMethod,
                placed.entrySet().stream()
                        .map(e -> names.get(e.getKey()) + " -> " + e.getValue().getId()
                                + (pinned.containsKey(e.getKey()) ? " (pinned)" : ""))
                        .collect(Collectors.joining("; ")));
        Map<K, String> result = new HashMap<>();
        placed.forEach((k, node) -> result.put(k, node.getId()));
        return result;
    }

    /**
     * Topology BFS from all sink indicators (top-down, against the data flow) or all source indicators (bottom-up, along
     * it), level by level. Within a level, top-down takes the most downstream node first and bottom-up the most upstream
     * one (topological order of the data flow, ties by id): e.g. of two cloud nodes N1 -> N2 that both feed the sink,
     * top-down fills N2 first, so that N1 can still send to it.
     */
    private List<ComputeNode> bfsNodes(boolean topDown) {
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
        return bfsNodes;
    }

    /**
     * Topology-respecting greedy: each operator goes to the first node in BFS order that has a free slot, that lies on a
     * path from a source to a sink indicator, that the nodes of the pinned sources below it can reach, that its already
     * placed inputs can send to, and that can send to its already placed consumers.
     */
    private <K> void greedy(
            List<K> order,
            List<ComputeNode> bfsNodes,
            Map<ComputeNode, Integer> slots,
            Map<K, ComputeNode> placed,
            Map<K, Set<ComputeNode>> sourceNodesBelow,
            Map<K, ? extends Collection<K>> dependencies,
            Map<K, ? extends Collection<K>> reverseDependencies) {
        int idx = 0;
        for (K vertexId : order) {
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
            LOG.debug("Assigned operator {} to compute node {}", vertexId, target.getId());
        }
    }

    /**
     * HYBRID's push-down set: the stateless one-input operators (Calc, WatermarkAssigner) reached from a source through
     * such operators that reduce the rows themselves - a Calc with a filter (where) or with fewer columns than its input -
     * or whose consumers are all pushed down (on a chain: up to its last reducing operator). Only the plan is used: the
     * operator kinds and the column lists of the descriptions, no statistics.
     */
    static <K> Set<K> pushDown(
            List<K> srcIds,
            Map<K, String> names,
            Map<K, String> descriptions,
            Map<K, ? extends Collection<K>> dependencies,
            Map<K, ? extends Collection<K>> reverseDependencies) {
        Map<K, Boolean> memo = new HashMap<>();
        Set<K> result = new LinkedHashSet<>();
        Deque<K> queue = new ArrayDeque<>(srcIds);
        Set<K> seen = new HashSet<>();
        while (!queue.isEmpty()) {
            for (K c : reverseDependencies.get(queue.poll())) {
                if (seen.add(c) && pushed(c, memo, names, descriptions, dependencies, reverseDependencies)) {
                    result.add(c);
                    queue.add(c);
                }
            }
        }
        return result;
    }

    private static <K> boolean pushed(
            K id,
            Map<K, Boolean> memo,
            Map<K, String> names,
            Map<K, String> descriptions,
            Map<K, ? extends Collection<K>> dependencies,
            Map<K, ? extends Collection<K>> reverseDependencies) {
        Boolean known = memo.get(id);
        if (known != null) return known;
        String kind = operatorKind(names.get(id));
        boolean result = false;
        if ((kind.equals("Calc") || kind.equals("WatermarkAssigner")) && dependencies.get(id).size() == 1) {
            K input = dependencies.get(id).iterator().next();
            String description = descriptions.getOrDefault(id, "");
            Integer out = kind.equals("Calc") ? columns(description) : null;
            Integer in = columnsOf(input, names, descriptions, dependencies);
            boolean reducing = kind.equals("Calc")
                    && (description.contains("where=[") || (out != null && in != null && out < in));
            result = reducing
                    || (!reverseDependencies.get(id).isEmpty()
                            && reverseDependencies.get(id).stream().allMatch(c -> pushed(
                                    c, memo, names, descriptions, dependencies, reverseDependencies)));
        }
        memo.put(id, result);
        return result;
    }

    /** "Calc[3]" -> "Calc", "[3]:Calc(...)" -> "Calc", "Source: bids[1]" -> "Source: bids". */
    private static String operatorKind(String name) {
        String n = name == null ? "" : name.replaceFirst("^\\[\\d+\\]:", "");
        int i = n.indexOf('[');
        int j = n.indexOf('(');
        int end = i < 0 ? j : (j < 0 ? i : Math.min(i, j));
        return (end < 0 ? n : n.substring(0, end)).trim();
    }

    /** Columns an operator emits: its own select/fields list, else (watermark assigner) its input's. */
    private static <K> Integer columnsOf(
            K id, Map<K, String> names, Map<K, String> descriptions, Map<K, ? extends Collection<K>> dependencies) {
        Integer own = operatorKind(names.get(id)).equals("WatermarkAssigner") ? null : columns(descriptions.getOrDefault(id, ""));
        if (own != null) return own;
        Collection<K> inputs = dependencies.get(id);
        return inputs.size() == 1 ? columnsOf(inputs.iterator().next(), names, descriptions, dependencies) : null;
    }

    /** The number of top-level entries of select=[...] (a Calc) or fields=[...] (a table source scan), or null. */
    static Integer columns(String description) {
        for (String key : new String[] {"select=[", "fields=["}) {
            int i = description.indexOf(key);
            if (i < 0) continue;
            int depth = 0;
            int count = 1;
            boolean empty = true;
            for (int j = i + key.length(); j < description.length(); j++) {
                char ch = description.charAt(j);
                if (ch == '(' || ch == '[' || ch == '{') depth++;
                else if (ch == ')' || ch == ']' || ch == '}') {
                    if (depth == 0) return empty ? 0 : count;
                    depth--;
                } else if (ch == ',' && depth == 0) count++;
                else if (!Character.isWhitespace(ch)) empty = false;
            }
        }
        return null;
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