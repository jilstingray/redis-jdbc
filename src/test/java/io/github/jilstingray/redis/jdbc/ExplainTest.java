package io.github.jilstingray.redis.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import io.lettuce.core.cluster.SlotHash;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

class ExplainTest {
    @Test
    void selectOnly() throws Exception {
        for (String bad :
                List.of(
                        "DELETE FROM redis_keys WHERE key_name='k'",
                        "UPDATE redis_strings SET value='v' WHERE key_name='k'",
                        "INSERT INTO redis_strings(key_name,value) VALUES ('k','v')",
                        "SET k v",
                        "SELECT * FROM redis_keys; DEL k",
                        "ANALYZE SELECT * FROM redis_keys"))
            assertThrows(
                    SQLSyntaxErrorException.class,
                    () -> SqlAstBuilder.parse("EXPLAIN ANALYZE " + bad));
        var select =
                new Sql(
                        "/* trace */ explain analyze SELECT key_name AS analyze FROM redis_keys",
                        Map.of(),
                        "db0",
                        0);
        assertEquals(Ast.Explain.ANALYZE, select.explain);
        assertEquals(List.of("analyze"), select.labels);
        assertEquals(
                Ast.Explain.PLAN,
                new Sql("EXPLAIN SELECT * FROM redis_keys", Map.of(), "db0", 0).explain);
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void actualCountsAndTimings() throws Exception {
        String key = "report:" + UUID.randomUUID();
        String source = " FROM redis_hashes WHERE key_name='" + key + "'";
        try (var c =
                        DriverManager.getConnection(
                                "jdbc:redissql://127.0.0.1:"
                                        + System.getProperty("redis.port")
                                        + "/0");
                var s = c.createStatement()) {
            try {
                s.execute("HSET " + key + " a hello b hello c world");
                c.setReadOnly(true);
                try (var rs = s.executeQuery("EXPLAIN SELECT 1 / 0" + source)) {
                    assertTrue(rs.next());
                    assertEquals("HSCAN", rs.getString(2));
                    assertNull(rs.getObject("redis_calls"));
                    assertNull(rs.getObject("actual_rows"));
                    assertNull(rs.getObject("time_ms"));
                    assertFalse(rs.next());
                }
                assertThrows(
                        SQLException.class,
                        () -> s.executeQuery("EXPLAIN ANALYZE SELECT 1 / 0" + source));
                assertThrows(
                        SQLException.class,
                        () ->
                                s.execute(
                                        "EXPLAIN ANALYZE DELETE FROM redis_keys WHERE key_name='"
                                                + key
                                                + "'"));
                try (var rs = s.executeQuery("EXPLAIN ANALYZE SELECT COUNT(*)" + source)) {
                    assertTrue(rs.next());
                    assertEquals("PLAN", rs.getString("row_type"));
                    assertEquals("HLEN", rs.getString("redis_command"));
                    assertEquals(3L, rs.getObject("rows_matched"));
                    assertEquals(0L, rs.getObject("rows_examined"));
                    assertEquals(1L, rs.getObject("actual_rows"));
                    assertEquals(2L, rs.getObject("redis_calls"));
                    assertTrue((Double) rs.getObject("time_ms") >= 0);
                    for (String cmd : List.of("TYPE", "HLEN")) {
                        assertTrue(rs.next());
                        assertEquals(cmd, rs.getString("redis_command"));
                        assertEquals(1L, rs.getObject("redis_calls"));
                        assertTrue(rs.getDouble("time_ms") >= 0);
                    }
                    assertFalse(rs.next());
                }
                try (var p =
                        c.prepareStatement(
                                "EXPLAIN ANALYZE SELECT DISTINCT value"
                                        + source
                                        + " AND value=? ORDER BY value LIMIT 1")) {
                    for (String val : List.of("hello", "absent")) {
                        p.setString(1, val);
                        try (var rs = p.executeQuery()) {
                            assertTrue(rs.next());
                            assertEquals(3, rs.getLong("rows_examined"));
                            assertEquals(val.equals("hello") ? 2 : 0, rs.getLong("rows_matched"));
                            assertEquals(val.equals("hello") ? 1 : 0, rs.getLong("actual_rows"));
                            assertEquals(1, rs.getLong("keys_visited"));
                        }
                    }
                }
                try (var rs = s.executeQuery("EXPLAIN ANALYZE SELECT *" + source + " LIMIT 0")) {
                    assertTrue(rs.next());
                    assertEquals(0L, rs.getObject("redis_calls"));
                    assertEquals(0L, rs.getObject("actual_rows"));
                    assertFalse(rs.next());
                }
            } finally {
                c.setReadOnly(false);
                s.execute("DEL " + key);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.cluster.url", matches = ".+")
    void clusterRoutes() throws Exception {
        String prefix = "analysis:" + UUID.randomUUID() + ":";
        String a = prefix + "{a}", b = prefix + "{b}", d = prefix + "{c}";
        try (var c = DriverManager.getConnection(System.getProperty("redis.cluster.url"));
                var s = c.createStatement()) {
            try {
                for (String key : List.of(a, b, d)) s.execute("SET " + key + " x EX 120");
                try (var p =
                        c.prepareStatement(
                                "EXPLAIN SELECT value FROM redis_strings WHERE key_name=?")) {
                    for (String key : List.of(a, b, d, "中文{标签}")) {
                        p.setString(1, key);
                        try (var rs = p.executeQuery()) {
                            assertTrue(rs.next());
                            assertEquals("SINGLE_SLOT", rs.getString("routing"));
                            assertEquals(
                                    SlotHash.getSlot(key.getBytes(StandardCharsets.UTF_8)),
                                    rs.getInt("slot"));
                            assertNotNull(rs.getString("node"));
                            assertNull(rs.getObject("keys_visited"));
                            assertFalse(rs.next());
                        }
                    }
                }
                String select =
                        "EXPLAIN ANALYZE SELECT value,ttl FROM redis_strings WHERE key_name ";
                try (var rs = s.executeQuery(select + "IN ('" + a + "','" + a + "2')")) {
                    assertTrue(rs.next());
                    assertEquals("SINGLE_SLOT", rs.getString("routing"));
                    assertEquals(2, rs.getLong("planned_keys"));
                    assertEquals(2, rs.getLong("keys_visited"));
                    assertEquals(1, rs.getLong("actual_rows"));
                    assertEquals(2, rs.getLong("redis_calls"));
                }
                for (String condition :
                        List.of(
                                "IN ('" + a + "','" + b + "','" + d + "','" + a + "')",
                                "LIKE '" + prefix + "%'")) {
                    try (var rs = s.executeQuery(select + condition)) {
                        assertTrue(rs.next());
                        assertEquals(3, rs.getLong("actual_rows"));
                        assertEquals(3, rs.getLong("keys_visited"));
                        assertEquals(
                                condition.startsWith("IN") ? "MULTI_SHARD" : "ALL_SHARDS",
                                rs.getString("routing"));
                        long total = 0, calls = 0;
                        Set<String> nodes = new HashSet<>();
                        while (rs.next()) {
                            if ("ROUTE".equals(rs.getString("row_type"))) {
                                assertNotNull(rs.getString("slot"));
                                nodes.add(rs.getString("node"));
                                total += rs.getLong("keys_visited");
                            } else calls += rs.getLong("redis_calls");
                        }
                        assertEquals(3, total);
                        assertTrue(nodes.size() > 1);
                        assertTrue(calls >= 4);
                    }
                }
            } finally {
                s.execute("DEL " + a + " " + b + " " + d);
            }
        }
    }
}
