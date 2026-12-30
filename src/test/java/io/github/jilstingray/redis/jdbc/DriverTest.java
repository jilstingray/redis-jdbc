package io.github.jilstingray.redis.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.sql.*;
import java.util.*;

class DriverTest {
    @Test
    void patterns() {
        assertTrue(Engine.matches("表:_:%".codePoints().toArray(), "表:🍎:abc"));
        assertTrue(Engine.matches("abc%a%z".codePoints().toArray(), "abcaaazz"));
        assertFalse(Engine.matches("a_%".codePoints().toArray(), "a"));
        assertFalse(Engine.matches("a%b".codePoints().toArray(), "aa"));
    }

    @Test
    void guard() {
        for (String sql :
                List.of(
                        "delete from redis_keys",
                        "delete from redis_keys where key_name like 'a%'",
                        "update redis_hashes set value='test' where key_name='a'",
                        "delete from redis_keys where key_name='a' or key_name='b'",
                        "update redis_strings set value='test' where key_name='a' limit 0",
                        "delete from db2.redis_keys where key_name='a'",
                        "delete from redis_keys where key_name='a'; delete from redis_keys"))
            assertThrows(SQLException.class, () -> new Sql(sql, Map.of(), "db0", 0), sql);
    }

    @Test
    void grammar() throws Exception {
        for (String sql :
                List.of(
                        "SELECT t.* FROM db0.redis_keys AS t WHERE t.key_name LIKE 'a%' LIMIT 5"
                                + " OFFSET 1",
                        "SELECT \"value\" FROM \"redis_strings\" WHERE \"key_name\" = 'a'",
                        "UPDATE db0.redis_hashes t SET t.value = ? WHERE (t.key_name=?) AND"
                                + " (t.field_name=?)",
                        "INSERT INTO redis_strings (key_name,value) VALUES ('one','two')",
                        "DELETE FROM redis_keys WHERE key_name = 'a'"))
            new Sql(sql, Map.of(1, "v", 2, "a", 3, "b"), "db0", 0);
    }

    @Test
    @EnabledIfSystemProperty(named = "redis.port", matches = "[0-9]+")
    void integration() throws Exception {
        try (var c =
                        DriverManager.getConnection(
                                "jdbc:redissql://127.0.0.1:"
                                        + System.getProperty("redis.port")
                                        + "/0");
                var s = c.createStatement()) {
            var md = c.getMetaData();
            var tables = md.getTables(null, null, "%", null);
            int n = 0;
            while (tables.next()) n++;
            assertEquals(6, n);
            var keys = md.getPrimaryKeys("db0", null, "redis_hashes");
            assertTrue(keys.next());
            assertEquals("key_name", keys.getString("COLUMN_NAME"));
            assertTrue(keys.next());
            assertEquals("field_name", keys.getString("COLUMN_NAME"));
            String k = "jdbc:" + UUID.randomUUID();
            String h = k + ":hash";
            String where = " where key_name='" + k + "'";
            String hashWhere = " where key_name='" + h + "' and field_name='name'";
            String insert =
                    "insert into redis_strings(key_name,value) values ('" + k + "','before')";
            assertEquals(1, s.executeUpdate(insert));
            assertThrows(
                    SQLIntegrityConstraintViolationException.class, () -> s.executeUpdate(insert));
            assertEquals(1, s.executeUpdate("update redis_keys set ttl=600" + where));
            try (var p =
                    c.prepareStatement("UPDATE db0.redis_strings SET value=? WHERE key_name=?")) {
                p.setString(1, "a'b; 张三");
                p.setString(2, k);
                p.addBatch();
                assertArrayEquals(new int[] {1}, p.executeBatch());
            }
            var rs = s.executeQuery("select * from redis_strings" + where);
            assertTrue(rs.next());
            assertEquals("a'b; 张三", rs.getString(2));
            assertTrue(rs.getLong(3) > 0);
            assertEquals(
                    1,
                    s.executeUpdate(
                            "insert into redis_hashes(key_name,field_name,value) values ('"
                                    + h
                                    + "','name','before')"));
            assertEquals(1, s.executeUpdate("update redis_hashes set value='after'" + hashWhere));
            rs = s.executeQuery("select value from redis_hashes" + hashWhere);
            assertTrue(rs.next());
            assertEquals("after", rs.getString(1));
            rs =
                    s.executeQuery(
                            "select * from redis_keys where key_name like '" + k + "%' limit 2");
            assertTrue(rs.next());
            assertTrue(rs.next());
            assertFalse(rs.next());
            assertEquals(1, s.executeUpdate("delete from redis_hashes" + hashWhere));
            assertEquals(1, s.executeUpdate("delete from redis_keys" + where));
            assertEquals(0, s.executeUpdate("update redis_strings set value='missing'" + where));
        }
    }
}
