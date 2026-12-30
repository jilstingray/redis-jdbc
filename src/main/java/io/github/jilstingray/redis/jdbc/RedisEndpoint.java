package io.github.jilstingray.redis.jdbc;

import io.lettuce.core.ReadFrom;
import io.lettuce.core.RedisURI;

import java.net.URI;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;

/** Validates the public JDBC URL before creating any network resources. */
record RedisEndpoint(Mode mode, List<Node> nodes, int database, String master, ReadFrom readFrom) {
    enum Mode {
        DIRECT("jdbc:redissql://"),
        MASTER_REPLICA("jdbc:redissql:masterreplica://"),
        SENTINEL("jdbc:redissql:sentinel://"),
        CLUSTER("jdbc:redissql:cluster://");

        final String prefix;

        Mode(String prefix) {
            this.prefix = prefix;
        }
    }

    record Node(String host, int port) {}

    static Mode modeOf(String url) {
        if (url != null) for (Mode m : Mode.values()) if (url.startsWith(m.prefix)) return m;
        return null;
    }

    private static SQLException invalid(String message) {
        return new SQLException(message, "08001");
    }

    static RedisEndpoint parse(String url, Properties props) throws SQLException {
        Mode mode = modeOf(url);
        if (mode == null) throw invalid("Unknown Redis JDBC URL");
        String[] parts = url.substring(mode.prefix.length()).split("[?]", -1);
        if (parts.length > 2 || url.contains("#") || url.contains("@"))
            throw invalid("Credentials and fragments are not allowed in Redis URLs");
        String[] path = parts[0].split("/", -1);
        if (path.length > 2 || path.length == 2 && !path[1].matches("[0-9]*"))
            throw invalid("Expected /database");
        int db;
        try {
            db = path.length == 1 || path[1].isEmpty() ? 0 : Integer.parseInt(path[1]);
        } catch (NumberFormatException e) {
            throw invalid("Invalid database number");
        }
        if (mode == Mode.CLUSTER && db != 0)
            throw invalid("Redis Cluster supports only database 0");
        List<Node> nodes = new ArrayList<>();
        for (String entry : path[0].split(",", -1)) {
            URI uri;
            try {
                uri = URI.create("redis://" + entry);
            } catch (IllegalArgumentException e) {
                throw invalid("Invalid Redis host or port");
            }
            if (uri.getHost() == null
                    || entry.endsWith(":")
                    || uri.getPort() == 0
                    || uri.getPort() > 65535)
                throw invalid("Expected host[:port] or [IPv6][:port]");
            String host = uri.getHost();
            if (host.startsWith("[")) host = host.substring(1, host.length() - 1);
            int port = uri.getPort() < 0 ? (mode == Mode.SENTINEL ? 26379 : 6379) : uri.getPort();
            var node = new Node(host, port);
            if (nodes.contains(node)) throw invalid("Duplicate Redis node");
            nodes.add(node);
        }
        if (mode == Mode.DIRECT && nodes.size() != 1) throw invalid("Direct mode expects one host");

        Map<String, String> options = new HashMap<>();
        if (parts.length == 2) {
            for (String option : parts[1].split("&", -1)) {
                String[] pair = option.split("=", -1);
                if (pair.length != 2
                        || pair[1].isEmpty()
                        || !(pair[0].equals("readFrom") || pair[0].equals("master"))
                        || options.put(pair[0], pair[1]) != null)
                    throw invalid("Unknown, empty or repeated Redis URL option");
            }
        }
        String master = options.getOrDefault("master", props.getProperty("master", ""));
        if (mode == Mode.SENTINEL) {
            if (!master.matches("[A-Za-z0-9_.-]+"))
                throw invalid("Sentinel requires master=<name>");
        } else if (!master.isEmpty()
                || !props.getProperty("sentinelPassword", "").isEmpty()
                || !props.getProperty("sentinelUser", "").isEmpty())
            throw invalid("Sentinel settings require Sentinel mode");
        String policy = options.getOrDefault("readFrom", props.getProperty("readFrom", "master"));
        ReadFrom readFrom =
                switch (policy.toLowerCase(Locale.ROOT)) {
                    case "master" -> ReadFrom.UPSTREAM;
                    case "masterpreferred" -> ReadFrom.UPSTREAM_PREFERRED;
                    case "replica" -> ReadFrom.REPLICA;
                    case "replicapreferred" -> ReadFrom.REPLICA_PREFERRED;
                    default -> throw invalid(
                            "Expected readFrom=master, masterPreferred, replica or"
                                + " replicaPreferred");
                };
        if (mode == Mode.DIRECT && (parts.length == 2 || readFrom != ReadFrom.UPSTREAM))
            throw invalid("Direct mode does not route reads");
        return new RedisEndpoint(mode, List.copyOf(nodes), db, master, readFrom);
    }

    private RedisURI.Builder builder(Properties props, boolean sentinel) throws SQLException {
        String ssl = props.getProperty("ssl", "false");
        if (!ssl.equalsIgnoreCase("false") && !ssl.equalsIgnoreCase("true"))
            throw invalid("Invalid ssl property");
        var b =
                RedisURI.builder()
                        .withSsl(Boolean.parseBoolean(ssl))
                        .withTimeout(Duration.ofSeconds(5))
                        .withDatabase(sentinel ? 0 : database);
        String user = props.getProperty(sentinel ? "sentinelUser" : "user", "");
        String password = props.getProperty(sentinel ? "sentinelPassword" : "password", "");
        if (!password.isEmpty()) {
            if (user.isBlank()) b.withPassword(password.toCharArray());
            else b.withAuthentication(user, password);
        } else if (sentinel && !user.isEmpty())
            throw invalid("sentinelUser requires sentinelPassword");
        return b;
    }

    List<RedisURI> uris(Properties props) throws SQLException {
        var endpoints = new ArrayList<RedisURI>();
        for (Node node : nodes)
            endpoints.add(
                    builder(props, mode == Mode.SENTINEL)
                            .withHost(node.host)
                            .withPort(node.port)
                            .build());
        if (mode != Mode.SENTINEL) return endpoints;
        var sentinel = builder(props, false).withSentinelMasterId(master);
        endpoints.forEach(sentinel::withSentinel);
        return List.of(sentinel.build());
    }
}
