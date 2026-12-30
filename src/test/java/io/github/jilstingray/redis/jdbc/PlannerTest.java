package io.github.jilstingray.redis.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.sql.*;
import java.util.*;

class PlannerTest {
    private Sql parse(String text) throws SQLException {
        return new Sql(text, Map.of(), "db0", 0);
    }

    @Test
    void rejectsMalformedOrUnsafeStatements() {
        for (String text :
                List.of(
                        "delete from redis_keys where key_name='x' @",
                        "delete from redis_keys where key_name='x' and key_name='y'",
                        "delete from redis_keys where key_name='x' or key_name='y'",
                        "delete from redis_keys where key_name=NULL",
                        "delete from redis_keys where other.key_name='x'",
                        "update redis_strings set value='x' where key_name='a'; DEL b",
                        "select key_name, count(*) from redis_keys group by key_type",
                        "select sum(count(*)) from redis_keys",
                        "select * from redis_keys where count(*)>0",
                        "select * from redis_keys where key_name='broken",
                        "select * from redis_keys where key_name = ?",
                        "select * from redis_keys limit -1",
                        "select * from redis_keys join redis_strings on 1=1",
                        "explain delete from redis_keys where key_name='x'"))
            assertThrows(SQLException.class, () -> parse(text), text);
        var error =
                assertThrows(
                        SQLSyntaxErrorException.class,
                        () -> parse("select * from redis_keys\nwhere @"));
        assertTrue(error.getMessage().contains("line 2"));
    }

    @Test
    void endpointPrefixes() {
        var driver = new RedisDriver();
        assertTrue(driver.acceptsURL("jdbc:redissql:cluster://127.0.0.1:7000/0"));
        assertTrue(driver.acceptsURL("jdbc:redissql:sentinel://127.0.0.1:26379/0"));
        for (String endpoint :
                List.of(
                        "a:6379,b:6379/0",
                        "user:pass@host/0",
                        "host/0?readOnly=true",
                        "host/-1",
                        "host:65536/0",
                        "host/1/2"))
            assertThrows(
                    SQLException.class,
                    () -> driver.connect("jdbc:redissql://" + endpoint, new Properties()));
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void readOnlyProperty() throws Exception {
        var props = new Properties();
        props.setProperty("readOnly", "true");
        try (var c =
                        DriverManager.getConnection(
                                "jdbc:redissql://127.0.0.1:"
                                        + System.getProperty("redis.port")
                                        + "/0",
                                props);
                var s = c.createStatement()) {
            assertTrue(c.isReadOnly());
            String k = "readonly:" + UUID.randomUUID();
            assertEquals(
                    "25006",
                    assertThrows(SQLException.class, () -> s.execute("DEL " + k)).getSQLState());
            assertEquals(
                    "25006",
                    assertThrows(
                                    SQLException.class,
                                    () ->
                                            s.executeUpdate(
                                                    "DELETE FROM redis_keys WHERE key_name='"
                                                            + k
                                                            + "'"))
                            .getSQLState());
            assertTrue(s.execute("EXPLAIN SELECT * FROM redis_keys LIMIT 1"));
        }
    }

    @Test
    void planSelection() throws Exception {
        assertEquals(
                "HLEN",
                parse("select count(*) from redis_hashes where key_name='a'").plan.command());
        assertEquals(
                "HSCAN",
                parse("select count(*) from redis_hashes where key_name='a' and value='1'")
                        .plan
                        .command());
        assertEquals(
                "ZSCAN",
                parse(
                                "select * from redis_zsets where key_name='a' and score>0 order by"
                                    + " score desc limit 2")
                        .plan
                        .command());
        assertNull(
                parse("select * from redis_strings where key_name='a' or value='b'")
                        .where
                        .get("key_name"));
        assertEquals(
                "a'b",
                parse("/*hello*/ delete from redis_keys where key_name='a''b'; -- ok")
                        .where
                        .get("key_name"));
    }

    private static List<List<Object>> rows(Statement s, String sql) throws SQLException {
        var result = new ArrayList<List<Object>>();
        try (var rs = s.executeQuery(sql)) {
            while (rs.next()) {
                var row = new ArrayList<Object>();
                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++)
                    row.add(rs.getObject(i));
                result.add(row);
            }
        }
        return result;
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void aggregateAndPushdown() throws Exception {
        String k = "plan:" + UUID.randomUUID();
        String keys =
                " WHERE key_name IN ('"
                        + k
                        + "a','"
                        + k
                        + "b','"
                        + k
                        + "h','"
                        + k
                        + "n','"
                        + k
                        + "a')";
        String hash = " FROM redis_hashes WHERE key_name='" + k + "h'";
        String zset = " FROM redis_zsets WHERE key_name='" + k + "z'";
        try (var c =
                        DriverManager.getConnection(
                                "jdbc:redissql://127.0.0.1:"
                                        + System.getProperty("redis.port")
                                        + "/0");
                var s = c.createStatement()) {
            try {
                s.execute("MSET " + k + "a Hello " + k + "b hello");
                s.execute("HSET " + k + "h a 1 b 2 c 3");
                s.execute("ZADD " + k + "z 1 aa 2 bb 3 cc");
                assertEquals(
                        List.of(List.of("string", 2L, 10L)),
                        rows(
                                s,
                                "SELECT key_type, COUNT(*) AS n, SUM(size) AS bytes FROM redis_keys"
                                        + keys
                                        + " GROUP BY key_type HAVING n > 1 ORDER BY n DESC"));
                assertEquals(
                        List.of(List.of("hello")),
                        rows(s, "SELECT DISTINCT lower(value) FROM redis_strings" + keys));
                assertEquals(
                        List.of(List.of("HELLO!", -1L, 11L), List.of("HELLO!", -1L, 11L)),
                        rows(
                                s,
                                "SELECT concat(upper(trim(value)), '!'), ttl, 1+length(value)*2"
                                    + " FROM redis_strings"
                                        + keys));
                assertEquals(
                        List.of(List.of("string", -1L)),
                        rows(
                                s,
                                "SELECT TYPE(key_name),TTL(key_name) FROM redis_keys WHERE"
                                    + " key_name='"
                                        + k
                                        + "a'"));
                assertEquals(
                        List.of(List.of("yes", 2L)),
                        rows(
                                s,
                                "SELECT CASE WHEN NULL IS NULL THEN 'yes' ELSE 'no' END,"
                                    + " coalesce(NULL,2)"
                                        + hash
                                        + " AND field_name='a' AND value IS NOT NULL"));
                assertEquals(List.of(List.of(3L)), rows(s, "SELECT COUNT(*)" + hash));
                assertEquals(
                        List.of(List.of("1"), List.of("3")),
                        rows(
                                s,
                                "SELECT value"
                                        + hash
                                        + " AND field_name IN ('c','a','a') ORDER BY field_name"));
                assertEquals(
                        List.of(List.of("bb")),
                        rows(s, "SELECT member" + zset + " ORDER BY score DESC LIMIT 1 OFFSET 1"));
                assertEquals(
                        List.of(List.of("bb"), List.of("cc")),
                        rows(
                                s,
                                "SELECT member"
                                        + zset
                                        + " AND score BETWEEN 1.5 AND 3 ORDER BY score"));
                assertEquals(
                        "ZREVRANGE",
                        rows(s, "EXPLAIN SELECT member" + zset + " ORDER BY score DESC LIMIT 2")
                                .get(0)
                                .get(1));
                assertEquals(
                        "HMGET",
                        rows(s, "EXPLAIN SELECT *" + hash + " AND field_name IN ('a','b')")
                                .get(0)
                                .get(1));
                try (var p =
                        c.prepareStatement(
                                "SELECT ? AS tag, member FROM redis_zsets WHERE key_name=? ORDER BY"
                                    + " score LIMIT ?,?")) {
                    p.setString(1, "ok");
                    p.setString(2, k + "z");
                    p.setInt(4, 1);
                    for (int i = 0; i < 3; i++) {
                        p.setInt(3, i);
                        try (var rs = p.executeQuery()) {
                            assertTrue(rs.next());
                            assertEquals("ok", rs.getString("tag"));
                            assertEquals(List.of("aa", "bb", "cc").get(i), rs.getString(2));
                            assertFalse(rs.next());
                        }
                    }
                }
            } finally {
                s.execute("DEL " + k + "a " + k + "b " + k + "h " + k + "z");
            }
        }
    }
}
