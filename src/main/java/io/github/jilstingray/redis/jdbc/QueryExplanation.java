package io.github.jilstingray.redis.jdbc;

import io.lettuce.core.ReadFrom;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import io.lettuce.core.cluster.models.partitions.Partitions;
import io.lettuce.core.cluster.models.partitions.RedisClusterNode;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

/** Per-execution diagnostics. Topology is a planning snapshot, never a network trace. */
final class QueryExplanation {
    private static final List<String> COLUMNS =
            List.of(
                    "operation",
                    "redis_command",
                    "key_name",
                    "processing",
                    "row_type",
                    "mode",
                    "routing",
                    "read_from",
                    "slot",
                    "node",
                    "replica_nodes",
                    "planned_keys",
                    "keys_visited",
                    "rows_examined",
                    "rows_matched",
                    "actual_rows",
                    "redis_calls",
                    "time_ms");
    private static final List<Integer> TYPES =
            COLUMNS.stream()
                    .map(
                            column ->
                                    switch (column) {
                                        case "planned_keys",
                                                "keys_visited",
                                                "rows_examined",
                                                "rows_matched",
                                                "actual_rows",
                                                "redis_calls" -> Types.BIGINT;
                                        case "time_ms" -> Types.DOUBLE;
                                        default -> Types.VARCHAR;
                                    })
                    .toList();

    private static final class Shard {
        final String address;
        final String replicas;
        final BitSet slots = new BitSet();
        long planned, visited;

        Shard(String address, String replicas) {
            this.address = address;
            this.replicas = replicas;
        }

        String ranges() {
            StringJoiner text = new StringJoiner(",");
            for (int i = slots.nextSetBit(0); i >= 0; ) {
                int end = slots.nextClearBit(i) - 1;
                text.add(i == end ? Integer.toString(i) : i + "-" + end);
                i = slots.nextSetBit(end + 1);
            }
            return text.toString();
        }
    }

    private static final class Calls {
        long count, nanos;
    }

    private final Sql query;
    private final RedisEndpoint endpoint;
    private final Partitions topology;
    private final Map<String, Shard> shards = new TreeMap<>();
    private final Map<String, Calls> commands = new LinkedHashMap<>();
    private final String routing;
    private final Long planned;
    private long visited;
    private Long actual, examined, matched;
    private Double elapsed;

    QueryExplanation(Sql query, RedisAccess access) {
        this.query = query;
        endpoint = access.endpoint;
        topology = access.partitions();
        String key = query.where.get("key_name");
        Set<String> keys = key != null ? Set.of(key) : query.pointKeys;
        planned = keys == null ? null : (long) keys.size();
        if (topology == null) {
            routing = endpoint.mode() == RedisEndpoint.Mode.DIRECT ? "DIRECT" : "ROLE_BASED";
        } else if (keys == null) {
            routing = "ALL_SHARDS";
            for (int slot = 0; slot < SlotHash.SLOT_COUNT; slot++) shard(slot).slots.set(slot);
        } else {
            for (String k : keys) {
                int slot = slot(k);
                Shard shard = shard(slot);
                shard.slots.set(slot);
                shard.planned++;
            }
            routing =
                    shards.size() > 1
                            ? "MULTI_SHARD"
                            : shards.values().iterator().next().slots.cardinality() > 1
                                    ? "MULTI_SLOT"
                                    : "SINGLE_SLOT";
        }
    }

    private static int slot(String key) {
        return SlotHash.getSlot(key.getBytes(StandardCharsets.UTF_8));
    }

    private static String address(String host, int port) {
        return (host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host) + ":" + port;
    }

    private static String address(RedisClusterNode node) {
        return address(node.getUri().getHost(), node.getUri().getPort());
    }

    private Shard shard(int slot) {
        RedisClusterNode primary = topology.getMasterBySlot(slot);
        if (primary == null) return shards.computeIfAbsent("", id -> new Shard(null, null));
        return shards.computeIfAbsent(
                primary.getNodeId(),
                id -> {
                    var replicas = new TreeSet<String>();
                    for (RedisClusterNode node : topology)
                        if (id.equals(node.getSlaveOf())) replicas.add(address(node));
                    return new Shard(
                            address(primary),
                            replicas.isEmpty() ? null : String.join(",", replicas));
                });
    }

    void visit(String key) {
        visited++;
        if (topology != null) shard(slot(key)).visited++;
    }

    // Only ANALYZE gets a wrapper. Count logical Lettuce calls, including TYPE and SCAN,
    // without changing the shared session or counting another statement's traffic.
    @SuppressWarnings("unchecked")
    RedisClusterCommands<String, String> instrument(RedisClusterCommands<String, String> target) {
        return (RedisClusterCommands<String, String>)
                Proxy.newProxyInstance(
                        RedisClusterCommands.class.getClassLoader(),
                        new Class<?>[] {RedisClusterCommands.class},
                        (proxy, method, args) -> {
                            String name =
                                    method.getName()
                                            .replace("WithScores", "")
                                            .toUpperCase(Locale.ROOT);
                            Calls calls = commands.computeIfAbsent(name, k -> new Calls());
                            calls.count++;
                            long start = System.nanoTime();
                            try {
                                return method.invoke(target, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            } finally {
                                calls.nanos += System.nanoTime() - start;
                            }
                        });
    }

    void asyncTtl() {
        commands.computeIfAbsent("TTL (pipeline)", k -> new Calls()).count++;
    }

    void complete(int rows, QueryResults results, long nanos) {
        actual = (long) rows;
        examined = results.examined();
        matched = results.matched();
        elapsed = nanos / 1_000_000.0;
    }

    private String readPolicy() {
        if (endpoint.mode() == RedisEndpoint.Mode.DIRECT) return null;
        ReadFrom policy = endpoint.readFrom();
        if (policy == ReadFrom.REPLICA) return "replica";
        if (policy == ReadFrom.REPLICA_PREFERRED) return "replicaPreferred";
        if (policy == ReadFrom.UPSTREAM_PREFERRED) return "masterPreferred";
        return "master";
    }

    ResultSet render() throws SQLException {
        List<Object[]> rows = new ArrayList<>();
        Shard single = shards.size() == 1 ? shards.values().iterator().next() : null;
        String node = single == null ? null : single.address;
        if (endpoint.mode() == RedisEndpoint.Mode.DIRECT) {
            var direct = endpoint.nodes().get(0);
            node = address(direct.host(), direct.port());
        }
        rows.add(
                new Object[] {
                    query.plan.operation().name(),
                    query.plan.command(),
                    query.where.get("key_name"),
                    query.plan.processing(query),
                    "PLAN",
                    endpoint.mode().name(),
                    routing,
                    readPolicy(),
                    single == null ? null : single.ranges(),
                    node,
                    single == null ? null : single.replicas,
                    planned,
                    actual == null ? null : visited,
                    examined,
                    matched,
                    actual,
                    actual == null
                            ? null
                            : commands.values().stream().mapToLong(c -> c.count).sum(),
                    elapsed
                });
        if (shards.size() > 1)
            for (Shard shard : shards.values()) {
                rows.add(
                        new Object[] {
                            "SHARD",
                            null,
                            null,
                            null,
                            "ROUTE",
                            endpoint.mode().name(),
                            routing,
                            readPolicy(),
                            shard.ranges(),
                            shard.address,
                            shard.replicas,
                            planned == null ? null : shard.planned,
                            actual == null ? null : shard.visited,
                            null,
                            null,
                            null,
                            null,
                            null
                        });
            }
        commands.forEach(
                (name, calls) ->
                        rows.add(
                                new Object[] {
                                    "REDIS",
                                    name,
                                    null,
                                    null,
                                    "COMMAND",
                                    endpoint.mode().name(),
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    calls.count,
                                    name.equals("TTL (pipeline)") ? null : calls.nanos / 1_000_000.0
                                }));
        return Tables.rows(query.catalog, null, COLUMNS, rows, TYPES, COLUMNS);
    }
}
