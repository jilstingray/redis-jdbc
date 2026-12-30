package io.github.jilstingray.redis.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import io.lettuce.core.ReadFrom;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.sql.*;
import java.util.*;

class TopologyTest {
    private static final String PREFIX = "jdbc:redissql:";

    @Test
    void parseTopology() throws Exception {
        var props = new Properties();
        props.setProperty("user", "data-user");
        props.setProperty("password", "data-pass");
        props.setProperty("sentinelUser", "monitor");
        props.setProperty("sentinelPassword", "monitor-pass");
        props.setProperty("readFrom", "replica");
        props.setProperty("ssl", "true");
        var config =
                RedisEndpoint.parse(
                        PREFIX
                                + "sentinel://[::1],s2:26380/3?master=cache&readFrom=replicaPreferred",
                        props);
        assertEquals(ReadFrom.REPLICA_PREFERRED, config.readFrom());
        var uri = config.uris(props).get(0);
        assertEquals("cache", uri.getSentinelMasterId());
        assertEquals(3, uri.getDatabase());
        assertEquals("data-user", uri.getUsername());
        assertTrue(uri.isSsl());
        assertEquals(2, uri.getSentinels().size());
        var monitor = uri.getSentinels().get(0);
        assertEquals("::1", monitor.getHost());
        assertEquals(26379, monitor.getPort());
        assertEquals("monitor", monitor.getUsername());
        assertTrue(monitor.isSsl());
        assertEquals(26380, uri.getSentinels().get(1).getPort());
        var cluster = RedisEndpoint.parse(PREFIX + "cluster://c1,c2:7001", new Properties());
        assertEquals(0, cluster.database());
        assertEquals(6379, cluster.nodes().get(0).port());
        assertEquals(ReadFrom.UPSTREAM, cluster.readFrom());
    }

    @Test
    void rejectInvalidSettings() {
        for (String url :
                List.of(
                        "cluster://a/1",
                        "cluster://a,b/?password=secret",
                        "cluster://a,,b/0",
                        "sentinel://s/0",
                        "sentinel://s?master=x&master=y",
                        "sentinel://s:0?master=x",
                        "sentinel://user:secret@s?master=x",
                        "cluster://a?master=x",
                        "masterreplica://a?readFrom=bad",
                        "masterreplica://a:6379,a/0",
                        "cluster://host:7000/0#invalid",
                        "sentinel://s?master="))
            assertThrows(
                    SQLException.class,
                    () -> RedisEndpoint.parse(PREFIX + url, new Properties()),
                    url);
    }

    private static Object scalar(Statement s, String text) throws SQLException {
        try (var rs = s.executeQuery(text)) {
            assertTrue(rs.next(), text);
            return rs.getObject(1);
        }
    }

    private static void routed(String url) throws Exception {
        String key = "route:" + UUID.randomUUID();
        try (var c = DriverManager.getConnection(url);
                var s = c.createStatement()) {
            assertTrue(c.isValid(3));
            assertEquals(url, c.getMetaData().getURL());
            try (var rs = s.executeQuery("EXPLAIN ANALYZE SELECT * FROM redis_keys LIMIT 0")) {
                assertTrue(rs.next());
                assertEquals("ROLE_BASED", rs.getString("routing"));
                assertEquals(0L, rs.getLong("redis_calls"));
                assertNull(rs.getString("node"));
                assertNull(rs.getString("slot"));
            }
            try {
                assertEquals("OK", scalar(s, "SET " + key + " before EX 90"));
                String where = " WHERE key_name='" + key + "'";
                assertEquals(1, s.executeUpdate("UPDATE redis_strings SET value='after'" + where));
                for (int i = 0; i < 100 && !"after".equals(scalar(s, "GET " + key)); i++)
                    Thread.sleep(50);
                assertEquals("after", scalar(s, "SELECT value FROM redis_strings" + where));
            } finally {
                s.execute("DEL " + key);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.masterreplica.url", matches = ".+")
    void masterReplica() throws Exception {
        routed(System.getProperty("redis.masterreplica.url"));
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.sentinel.url", matches = ".+")
    void sentinel() throws Exception {
        routed(System.getProperty("redis.sentinel.url"));
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.cluster.url", matches = ".+")
    void cluster() throws Exception {
        String prefix = "cluster:" + UUID.randomUUID() + ":";
        String a = prefix + "{a}", b = prefix + "{b}", d = prefix + "{c}", e = a + "2";
        String keys = String.join(" ", a, b, d, e);
        try (var c = DriverManager.getConnection(System.getProperty("redis.cluster.url"));
                var s = c.createStatement()) {
            assertTrue(c.isValid(3));
            assertEquals("db0", c.getCatalog());
            try {
                assertEquals("OK", scalar(s, "MSET " + a + " one " + e + " four"));
                assertEquals("OK", scalar(s, "SET " + b + " two"));
                assertEquals(
                        1,
                        s.executeUpdate(
                                "INSERT INTO redis_strings(key_name,value) VALUES ('"
                                        + d
                                        + "','three')"));
                assertEquals(
                        "0A000",
                        assertThrows(
                                        SQLException.class,
                                        () -> s.execute("MSET " + a + " bad " + b + " bad"))
                                .getSQLState());
                assertThrows(SQLException.class, () -> s.execute("RENAME " + a + " " + b));
                assertThrows(
                        SQLException.class, () -> s.execute("MSETNX " + a + " bad " + b + " bad"));
                var values = new ArrayList<String>();
                try (var rs = s.executeQuery("MGET " + d + " " + a + " " + b + " " + a)) {
                    while (rs.next()) values.add(rs.getString("value"));
                }
                assertEquals(List.of("three", "one", "two", "one"), values);
                assertEquals(4L, scalar(s, "EXISTS " + keys));
                assertTrue((Long) scalar(s, "DBSIZE") >= 4);
                assertEquals(
                        4L,
                        scalar(
                                s,
                                "SELECT COUNT(*) FROM redis_strings WHERE key_name LIKE '"
                                        + prefix
                                        + "%'"));
                assertEquals(
                        -3L,
                        scalar(
                                s,
                                "SELECT SUM(ttl) FROM redis_strings WHERE key_name IN ('"
                                        + a
                                        + "','"
                                        + b
                                        + "','"
                                        + d
                                        + "')"));
                Set<String> found = new HashSet<>();
                String cursor = "0";
                int pages = 0;
                do {
                    try (var rs =
                            s.executeQuery("SCAN " + cursor + " MATCH " + prefix + "* COUNT 100")) {
                        assertTrue(rs.next());
                        cursor = rs.getString("next_cursor");
                        do {
                            if (rs.getString(2) != null) found.add(rs.getString(2));
                        } while (rs.next());
                    }
                    assertTrue(++pages < 1000);
                } while (!cursor.equals("0"));
                assertEquals(Set.of(a, b, d, e), found);
                assertEquals(4L, scalar(s, "UNLINK " + keys));
            } finally {
                s.execute("DEL " + keys);
            }
        }
    }
}
