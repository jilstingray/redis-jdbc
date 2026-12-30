package io.github.jilstingray.redis.jdbc;

import io.lettuce.core.*;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.*;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import io.lettuce.core.cluster.models.partitions.Partitions;
import io.lettuce.core.masterreplica.MasterReplica;
import io.lettuce.core.masterreplica.StatefulRedisMasterReplicaConnection;

import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/** A JDBC connection owns both the Lettuce client and its logical connection. */
final class RedisAccess implements AutoCloseable {
    final RedisEndpoint endpoint;
    private final AbstractRedisClient client;
    private final StatefulConnection<String, String> connection;
    final RedisClusterCommands<String, String> sync;
    final RedisClusterAsyncCommands<String, String> async;
    private final Map<String, ScanCursor> cursors = new LinkedHashMap<>();

    private RedisAccess(
            RedisEndpoint endpoint,
            AbstractRedisClient client,
            StatefulConnection<String, String> connection,
            RedisClusterCommands<String, String> sync,
            RedisClusterAsyncCommands<String, String> async) {
        this.endpoint = endpoint;
        this.client = client;
        this.connection = connection;
        this.sync = sync;
        this.async = async;
    }

    static RedisAccess open(RedisEndpoint endpoint, Properties props) throws SQLException {
        var uris = endpoint.uris(props);
        var codec = new RedisDriver.TextCodec();
        AbstractRedisClient owner = null;
        try {
            if (endpoint.mode() == RedisEndpoint.Mode.CLUSTER) {
                var cluster = RedisClusterClient.create(uris);
                owner = cluster;
                var refresh =
                        ClusterTopologyRefreshOptions.builder()
                                .enableAllAdaptiveRefreshTriggers()
                                .enablePeriodicRefresh(Duration.ofSeconds(30))
                                .build();
                cluster.setOptions(
                        ClusterClientOptions.builder().topologyRefreshOptions(refresh).build());
                var connection = cluster.connect(codec);
                connection.setReadFrom(endpoint.readFrom());
                return new RedisAccess(
                        endpoint, cluster, connection, connection.sync(), connection.async());
            }
            var client = RedisClient.create(uris.get(0));
            owner = client;
            StatefulRedisConnection<String, String> connection;
            if (endpoint.mode() == RedisEndpoint.Mode.DIRECT) connection = client.connect(codec);
            else {
                StatefulRedisMasterReplicaConnection<String, String> routed =
                        uris.size() == 1
                                ? MasterReplica.connect(client, codec, uris.get(0))
                                : MasterReplica.connect(client, codec, uris);
                routed.setReadFrom(endpoint.readFrom());
                connection = routed;
            }
            return new RedisAccess(
                    endpoint, client, connection, connection.sync(), connection.async());
        } catch (RuntimeException e) {
            if (owner != null) owner.shutdown();
            throw new SQLException(
                    "Cannot open Redis " + endpoint.mode() + " connection", "08001", e);
        }
    }

    Partitions partitions() {
        return connection instanceof StatefulRedisClusterConnection<?, ?> cluster
                ? cluster.getPartitions().clone()
                : null;
    }

    boolean cluster() {
        return client instanceof RedisClusterClient;
    }

    boolean valid() {
        try {
            return connection.isOpen() && "PONG".equals(sync.ping());
        } catch (RedisException ex) {
            return false;
        }
    }

    // Redis's numeric cursor alone cannot identify the next shard. Keep Lettuce's
    // continuation (without the page's keys) behind a bounded per-connection token.
    synchronized String scan(String token, ScanArgs options, List<String> keys, int max)
            throws SQLException {
        ScanCursor cursor =
                token.equals("0")
                        ? ScanCursor.INITIAL
                        : cluster() ? cursors.get(token) : ScanCursor.of(token);
        if (cursor == null)
            throw new SQLException("Unknown cluster SCAN cursor; restart at 0", "24000");
        var page = sync.scan(keys::add, cursor, options);
        if (!cluster()) return page.getCursor();
        if (keys.size() > 10000 || max > 0 && keys.size() > max)
            throw new SQLException("Scan page too large; reduce COUNT or raise maxRows");
        cursors.remove(token);
        if (page.isFinished()) return "0";
        if (cursors.size() >= 64) cursors.remove(cursors.keySet().iterator().next());
        String next;
        do {
            next = Long.toString(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE));
        } while (cursors.containsKey(next));
        cursors.put(next, page);
        return next;
    }

    @Override
    public void close() {
        try {
            connection.close();
        } finally {
            client.shutdown();
        }
    }
}
