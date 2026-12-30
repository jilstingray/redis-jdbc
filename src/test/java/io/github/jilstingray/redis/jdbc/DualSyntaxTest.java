package io.github.jilstingray.redis.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.sql.*;
import java.util.*;

class DualSyntaxTest {
    @Test
    void routingAndParameters() throws Exception {
        String text = "-- editor\n /* source */ sEt 'MiXeD' ? EX 60;";
        assertTrue(NativeCommand.detect(text));
        assertFalse(NativeCommand.detect("select * from redis_keys"));
        assertFalse(NativeCommand.detect("GETTING a"));
        assertThrows(SQLException.class, () -> NativeCommand.detect("select 1;"));
        assertEquals(
                List.of("MiXeD", "a ; DEL b", "EX", "60"),
                NativeCommand.parse(text, Map.of(1, "a ; DEL b")).args());
        assertEquals(
                List.of("a", "", "?", "x\ny", "a;b"),
                NativeCommand.parse("MGET a '' '?' \"x\\ny\" 'a;b';", Map.of()).args());
        for (String bad :
                List.of(
                        "SET a ?",
                        "GET 'a",
                        "GET a; DEL a",
                        "SET a x\nDEL a",
                        "GET 'x'foo",
                        "FLUSHALL",
                        "EVAL 'return 1' 0",
                        "MULTI"))
            assertThrows(SQLException.class, () -> NativeCommand.parse(bad, Map.of()), bad);
    }

    @Test
    void sqlPredicatesAndGuards() throws Exception {
        var q =
                new Sql(
                        "SELECT key_name AS k FROM redis_keys WHERE (key_name='a' OR key_name='b')"
                            + " AND key_type IN ('string','hash') AND size BETWEEN 1 AND 10 ORDER"
                            + " BY size DESC, key_name LIMIT 2 OFFSET 1",
                        Map.of(),
                        "db0",
                        0);
        assertTrue(q.where.isEmpty());
        assertTrue(q.predicate.test(new Object[] {"b", "hash", -1L, 4L}));
        assertFalse(q.predicate.test(new Object[] {"a", "set", -1L, 2L}));
        assertEquals(List.of("k"), q.labels);
        for (String bad :
                List.of(
                        "DELETE FROM redis_lists WHERE key_name='a' AND item_index=0",
                        "DELETE FROM redis_sets WHERE key_name='a' AND member='b'",
                        "INSERT INTO redis_zsets(key_name,member,score) VALUES('a','b',2)",
                        "UPDATE redis_strings SET value='a' WHERE key_name IN ('x','y')"))
            assertThrows(SQLException.class, () -> new Sql(bad, Map.of(), "db0", 0), bad);
    }

    private static Object scalar(Statement s, String text) throws SQLException {
        try (var rs = s.executeQuery(text)) {
            assertTrue(rs.next(), text);
            Object value = rs.getObject(1);
            assertFalse(rs.next(), text);
            return value;
        }
    }

    private static String url() {
        return "jdbc:redissql://127.0.0.1:" + System.getProperty("redis.port") + "/0";
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void dualSyntax() throws Exception {
        String k = "dual:" + UUID.randomUUID();
        String where = " WHERE key_name='" + k + "'";
        try (var c = DriverManager.getConnection(url());
                var s = c.createStatement()) {
            try {
                assertTrue(s.execute("PING"));
                assertEquals(-1, s.getUpdateCount());
                assertTrue(s.getResultSet().next());
                assertEquals("PONG", s.getResultSet().getString("value"));
                assertNull(scalar(s, "GET " + k));
                assertThrows(SQLException.class, () -> s.executeUpdate("SET " + k + " bad"));
                assertThrows(SQLException.class, () -> s.addBatch("DEL " + k));
                assertEquals(0L, scalar(s, "EXISTS " + k));
                try (var p = c.prepareStatement("/* app */ SET ? ? EX 90;")) {
                    p.setString(1, k);
                    p.setString(2, "中文 'x'; DEL other");
                    assertEquals("OK", scalarResult(p));
                }
                assertEquals("string", scalar(s, "TYPE " + k));
                assertEquals(
                        "中文 'x'; DEL other", scalar(s, "SELECT value FROM redis_strings" + where));
                assertEquals(1, s.executeUpdate("UPDATE redis_strings SET value='hello'" + where));
                assertEquals("hello", scalar(s, "GET " + k));
                assertTrue((Long) scalar(s, "TTL " + k) > 0);
                assertEquals(
                        1L,
                        scalar(
                                s,
                                "SELECT COUNT(*) AS n FROM redis_strings"
                                        + where
                                        + " AND value LIKE 'he%' AND ttl > 0"));
                c.setReadOnly(true);
                assertEquals(
                        "25006",
                        assertThrows(SQLException.class, () -> s.executeQuery("DEL " + k))
                                .getSQLState());
                assertEquals("hello", scalar(s, "GET " + k));
                c.setReadOnly(false);
                var rs = s.executeQuery("MGET " + k + " " + k + ":missing " + k);
                assertTrue(rs.next());
                assertEquals("hello", rs.getString(2));
                assertTrue(rs.next());
                assertNull(rs.getString(2));
                assertTrue(rs.next());
                assertEquals("hello", rs.getString(2));
                assertTrue(s.executeQuery("SCAN 0 MATCH " + k + " COUNT 100").next());
            } finally {
                c.setReadOnly(false);
                s.execute("DEL " + k);
            }
        }
    }

    private static Object scalarResult(PreparedStatement p) throws SQLException {
        try (var rs = p.executeQuery()) {
            assertTrue(rs.next());
            return rs.getObject(1);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void collections() throws Exception {
        String k = "collections:" + UUID.randomUUID();
        String where = " WHERE key_name='" + k + "'";
        try (var c = DriverManager.getConnection(url());
                var s = c.createStatement()) {
            try {
                assertEquals(2L, scalar(s, "HSET " + k + " a 1 b 2"));
                assertEquals("2", scalar(s, "HGET " + k + " b"));
                assertTrue(s.executeQuery("HSCAN " + k + " 0 MATCH * COUNT 10").next());
                assertTrue(s.executeQuery("HGETALL " + k).next());
                assertEquals(
                        "b",
                        scalar(
                                s,
                                "SELECT field_name FROM redis_hashes"
                                        + where
                                        + " AND value != '1'"));
                s.execute("DEL " + k);
                assertEquals(3L, scalar(s, "RPUSH " + k + " a b c"));
                assertEquals("b", scalar(s, "LRANGE " + k + " 1 1"));
                assertEquals(
                        "c",
                        scalar(s, "SELECT value FROM redis_lists" + where + " AND item_index=2"));
                assertEquals(
                        "b",
                        scalar(
                                s,
                                "SELECT value FROM redis_lists"
                                        + where
                                        + " ORDER BY item_index DESC LIMIT 1 OFFSET 1"));
                s.execute("DEL " + k);
                assertEquals(2L, scalar(s, "SADD " + k + " x y"));
                assertTrue(s.executeQuery("SSCAN " + k + " 0").next());
                assertEquals(2L, scalar(s, "SELECT count(*) FROM redis_sets" + where));
                assertEquals(
                        "x",
                        scalar(s, "SELECT member FROM redis_sets" + where + " AND member='x'"));
                s.execute("DEL " + k);
                assertEquals(2L, scalar(s, "ZADD " + k + " 1.5 a 10 b"));
                assertEquals(1.5, scalar(s, "ZSCORE " + k + " a"));
                assertTrue(s.executeQuery("ZSCAN " + k + " 0").next());
                var stats =
                        s.executeQuery(
                                "SELECT COUNT(score) AS n, SUM(score) AS total, AVG(score) AS"
                                    + " mean_score, MAX(score) AS hi, MIN(member) AS first_member"
                                    + " FROM redis_zsets WHERE key_name IN ('"
                                        + k
                                        + "','"
                                        + k
                                        + "')");
                assertTrue(stats.next());
                assertEquals(2L, stats.getLong("n"));
                assertEquals(11.5, stats.getDouble("total"));
                assertEquals(5.75, stats.getDouble("mean_score"));
                assertEquals(10, stats.getDouble("hi"));
                assertEquals("a", stats.getString("first_member"));
                assertNull(
                        scalar(s, "SELECT SUM(score) FROM redis_zsets" + where + " AND score < 0"));
                var rs = s.executeQuery("ZRANGE " + k + " 0 -1 WITHSCORES");
                assertTrue(rs.next());
                assertEquals(1.5, rs.getDouble("score"));
                rs =
                        s.executeQuery(
                                "SELECT member AS winner FROM redis_zsets"
                                        + where
                                        + " AND score >= 1.5 ORDER BY score DESC LIMIT 1");
                assertTrue(rs.next());
                assertEquals("b", rs.getString("winner"));
                assertFalse(rs.next());
            } finally {
                s.execute("DEL " + k);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void sqlOnly() throws Exception {
        var props = new Properties();
        props.setProperty("syntax", "sql");
        try (var c = DriverManager.getConnection(url(), props);
                var s = c.createStatement()) {
            assertThrows(SQLException.class, () -> s.execute("PING"));
            assertThrows(SQLException.class, () -> s.execute("SELECT * FROM redis_keys; GET a"));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void nativeReplies() throws Exception {
        checkNativeReplies(url());
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.cluster.url", matches = ".+")
    void clusterReplies() throws Exception {
        checkNativeReplies(System.getProperty("redis.cluster.url"));
    }

    private static void checkNativeReplies(String jdbcUrl) throws Exception {
        String key = "replies:{" + UUID.randomUUID() + "}";
        try (var c = DriverManager.getConnection(jdbcUrl);
                var s = c.createStatement()) {
            try {
                String commands =
                        """
                        PING
                        ECHO ok
                        DBSIZE
                        TYPE @
                        EXISTS @
                        TTL @
                        PTTL @
                        SCAN 0 MATCH @
                        SET @ 2
                        SETEX @ 60 2
                        PSETEX @ 60000 2
                        SETNX @ 3
                        MSET @ 4 @b 5
                        MSETNX @ 5 @b 6
                        GET @
                        MGET @ @b
                        STRLEN @
                        GETRANGE @ 0 -1
                        INCR @
                        DECR @
                        INCRBY @ 3
                        DECRBY @ 2
                        APPEND @ z
                        EXPIRE @ 60
                        PEXPIRE @ 60000
                        PERSIST @
                        RENAME @ @b
                        RENAMENX @b @
                        DEL @
                        HSET @ a 1
                        HSETNX @ b 2
                        HINCRBY @ a 2
                        HGET @ a
                        HMGET @ a b
                        HGETALL @
                        HLEN @
                        HEXISTS @ a
                        HKEYS @
                        HVALS @
                        HSTRLEN @ a
                        HSCAN @ 0
                        HDEL @ a b
                        LPUSH @ a
                        RPUSH @ b
                        LSET @ 1 c
                        LLEN @
                        LINDEX @ 0
                        LRANGE @ 0 -1
                        LTRIM @ 0 -1
                        LREM @ 1 missing
                        LPOP @
                        RPOP @
                        SADD @ x
                        SCARD @
                        SISMEMBER @ x
                        SMEMBERS @
                        SSCAN @ 0
                        SREM @ x
                        ZADD @ 2 x
                        ZSCORE @ x
                        ZCARD @
                        ZCOUNT @ 0 3
                        ZRANGE @ 0 -1
                        ZREVRANGE @ 0 -1 WITHSCORES
                        ZSCAN @ 0
                        ZREM @ x
                        XLEN @
                        UNLINK @
                        """;
                for (String command : commands.lines().toList()) {
                    try (var rs = s.executeQuery(command.replace("@", key))) {
                        assertTrue(rs.next(), command);
                        assertNotNull(rs.getObject(1), command);
                        assertEquals(
                                rs.getMetaData().getColumnType(1),
                                rs.getObject(1) instanceof Long
                                        ? Types.BIGINT
                                        : rs.getObject(1) instanceof Double
                                                ? Types.DOUBLE
                                                : Types.VARCHAR,
                                command);
                    } catch (SQLException e) {
                        throw new AssertionError(command, e);
                    }
                }
            } finally {
                s.execute("DEL " + key + " " + key + "b");
            }
        }
    }
}
