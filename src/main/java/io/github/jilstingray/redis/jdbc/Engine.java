package io.github.jilstingray.redis.jdbc;

import io.lettuce.core.*;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;

import java.sql.*;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.sql.rowset.CachedRowSet;

final class Engine {
    private final RedisClusterCommands<String, String> r;
    private final RedisAccess access;
    private final Sql q;
    private final String key, field;
    private final QueryResults results;
    private final QueryExplanation report;
    private int work;
    private final int[] like;
    private final RedisDriver.Command command;

    Engine(RedisAccess redis, Sql query, RedisDriver.Command command) {
        this.command = command;
        access = redis;
        report = query.explain == Ast.Explain.NONE ? null : new QueryExplanation(query, redis);
        r = query.explain == Ast.Explain.ANALYZE ? report.instrument(redis.sync) : redis.sync;
        q = query;
        results = new QueryResults(q);
        key = q.where.get("key_name");
        field = q.where.get("field_name");
        like = q.pattern == null ? null : q.pattern.codePoints().toArray();
    }

    // Backtrack only to the latest percent sign. SQL "_" matches one Unicode code point.
    static boolean matches(int[] pattern, String input) {
        int i = 0, j = 0, star = -1, retry = 0;
        while (i < input.length()) {
            int c = input.codePointAt(i);
            if (j < pattern.length && pattern[j] == '%') {
                star = j++;
                retry = i;
            } else if (j < pattern.length && (pattern[j] == '_' || pattern[j] == c)) {
                i += Character.charCount(c);
                j++;
            } else if (star >= 0) {
                j = star + 1;
                retry += Character.charCount(input.codePointAt(retry));
                i = retry;
            } else return false;
        }
        while (j < pattern.length && pattern[j] == '%') j++;
        return j == pattern.length;
    }

    // A single atomic operation checks type and existence even if another client changed the row.
    private static final String WRITE =
            """
        local k,tab,op,f,v=KEYS[1],ARGV[1],ARGV[2],ARGV[3],ARGV[4]
        local t=redis.call('TYPE',k).ok
        if tab=='redis_keys' then
          if op=='delete' then return redis.call('DEL',k) end
          if v=='-1' then return redis.call('PERSIST',k) end
          return redis.call('EXPIRE',k,v)
        end
        local hash=tab=='redis_hashes'
        if t~='none' and t~=(hash and 'hash' or 'string') then return -2 end
        local exists=t~='none' and (not hash or redis.call('HEXISTS',k,f)==1)
        if op=='insert' and exists then return -1 end
        if op~='insert' and not exists then return 0 end
        if op=='delete' then
          if hash then return redis.call('HDEL',k,f) end
          return redis.call('DEL',k)
        end
        if hash then redis.call('HSET',k,f,v)
        elseif op=='insert' then redis.call('SET',k,v)
        else redis.call('SET',k,v,'KEEPTTL') end
        return 1
        """;

    int write() throws SQLException {
        String v = q.changes.getOrDefault("value", "");
        if (q.changes.containsKey("ttl")) {
            v = q.changes.get("ttl");
            if (!v.matches("-1|[1-9][0-9]{0,11}"))
                throw new SQLException("TTL requires positive seconds or -1");
        }
        long status =
                r.eval(
                        WRITE,
                        ScriptOutputType.INTEGER,
                        new String[] {key},
                        q.table.name(),
                        q.op,
                        field == null ? "" : field,
                        v);
        if (status == -1)
            throw new SQLIntegrityConstraintViolationException("Duplicate primary key", "23505");
        if (status == -2) throw new SQLException("Wrong Redis key type", "22005");
        return (int) status;
    }

    private boolean full() {
        return results.full();
    }

    private void check() throws SQLException {
        command.check();
        if (++work > 100000)
            throw new SQLException("Redis scan interrupted or over budget", "57014");
    }

    private void row(Object... values) throws SQLException {
        results.add(values);
    }

    private void multiGet() throws SQLException {
        var keys = List.copyOf(q.pointKeys);
        for (int start = 0; start < keys.size() && !full(); start += 128) {
            check();
            var page = keys.subList(start, Math.min(start + 128, keys.size()));
            if (report != null) page.forEach(report::visit);
            var entries = r.mget(page.toArray(String[]::new));
            var ttl = new HashMap<String, RedisFuture<Long>>();
            if (q.needed.contains("ttl")) {
                var async = access.async;
                for (var entry : entries)
                    if (entry.hasValue()) {
                        ttl.put(entry.getKey(), async.ttl(entry.getKey()));
                        if (report != null) report.asyncTtl();
                    }
            }
            for (var entry : entries) {
                check();
                if (!entry.hasValue() || full()) continue;
                String k = entry.getKey();
                try {
                    row(
                            k,
                            entry.getValue(),
                            ttl.containsKey(k) ? ttl.get(k).get(5, TimeUnit.SECONDS) : null);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SQLException("Interrupted", "57014", e);
                } catch (TimeoutException e) {
                    throw new SQLTimeoutException("TTL pipeline timeout", e);
                } catch (ExecutionException e) {
                    throw new SQLException("TTL pipeline failed", e);
                }
            }
        }
    }

    ResultSet read() throws SQLException {
        if (report == null) return executeSelect();
        if (q.explain == Ast.Explain.PLAN) return report.render();
        command.check();
        long start = System.nanoTime();
        try (var rows = executeSelect()) {
            report.complete(rows.size(), results, System.nanoTime() - start);
        }
        command.check();
        return report.render();
    }

    private CachedRowSet executeSelect() throws SQLException {
        if (q.limit == 0) return results.finish();
        if (q.plan.operation() == QueryPlanner.Access.MULTI_GET) multiGet();
        else if (key != null) visit(key);
        else if (q.pointKeys != null) {
            for (String k : q.pointKeys) {
                if (full()) break;
                check();
                visit(k);
            }
        } else {
            ScanCursor cursor = ScanCursor.INITIAL;
            var visited = new HashSet<String>();
            var args = ScanArgs.Builder.limit(128);
            // Push a literal LIKE prefix to Redis. Match the full pattern locally for Unicode "_".
            if (like != null) {
                StringBuilder prefix = new StringBuilder();
                for (char c : q.pattern.toCharArray()) {
                    if (c == '%' || c == '_') break;
                    if ("*?[]".indexOf(c) >= 0 || c == 92) prefix.append((char) 92);
                    prefix.append(c);
                }
                if (!prefix.isEmpty()) args.match(prefix + "*");
            }
            do {
                check();
                var page = r.scan(cursor, args);
                for (String k : page.getKeys()) {
                    check();
                    if (full()) break;
                    if (visited.add(k)) visit(k);
                }
                cursor = page;
            } while (!cursor.isFinished() && !full());
        }
        command.check();
        return results.finish();
    }

    private void visit(String k) throws SQLException {
        if (full() || like != null && !matches(like, k)) return;
        if (report != null) report.visit(k);
        String t = r.type(k);
        if (t.equals("none")) return;
        if (q.plan.operation() == QueryPlanner.Access.CARDINALITY) {
            String expectedType =
                    switch (q.plan.command()) {
                        case "HLEN" -> "hash";
                        case "LLEN" -> "list";
                        case "SCARD" -> "set";
                        case "ZCARD" -> "zset";
                        default -> throw new IllegalStateException("Unknown cardinality command");
                    };
            if (t.equals(expectedType)) {
                results.count(
                        switch (q.plan.command()) {
                            case "HLEN" -> r.hlen(k);
                            case "LLEN" -> r.llen(k);
                            case "SCARD" -> r.scard(k);
                            default -> r.zcard(k);
                        });
            }
            return;
        }
        switch (q.table.name()) {
            case "redis_keys" -> {
                Long size =
                        !q.needed.contains("size")
                                ? null
                                : switch (t) {
                                    case "hash" -> r.hlen(k);
                                    case "string" -> r.strlen(k);
                                    case "list" -> r.llen(k);
                                    case "set" -> r.scard(k);
                                    case "zset" -> r.zcard(k);
                                    case "stream" -> r.xlen(k);
                                    default -> null;
                                };
                row(k, t, q.needed.contains("ttl") ? r.ttl(k) : null, size);
            }
            case "redis_strings" -> {
                if (!t.equals("string")) return;
                String s = q.needed.contains("value") ? r.get(k) : "";
                if (s != null) row(k, s, q.needed.contains("ttl") ? r.ttl(k) : null);
            }
            case "redis_lists" -> {
                if (!t.equals("list")) return;
                if (q.where.containsKey("item_index")) {
                    long index = Long.parseLong(q.where.get("item_index"));
                    if (index < 0) return;
                    String value = r.lindex(k, index);
                    if (value != null) row(k, index, value);
                    return;
                }
                long index = 0;
                while (!full()) {
                    check();
                    var page = r.lrange(k, index, index + 127);
                    for (String v : page) {
                        if (full()) break;
                        check();
                        row(k, index++, v);
                    }
                    if (page.size() < 128) break;
                }
            }
            case "redis_sets", "redis_zsets" -> {
                boolean sorted = q.table.name().equals("redis_zsets");
                if (!t.equals(sorted ? "zset" : "set")) return;
                if (q.plan.operation() == QueryPlanner.Access.RANK_RANGE) {
                    long end = (long) q.offset + q.limit - 1;
                    var page =
                            q.descending.get(0)
                                    ? r.zrevrangeWithScores(k, q.offset, end)
                                    : r.zrangeWithScores(k, q.offset, end);
                    // Redis has already applied ordering and pagination.
                    for (var entry : page) {
                        check();
                        row(k, entry.getValue(), entry.getScore());
                    }
                    return;
                }
                String member = q.where.get("member");
                if (member != null) {
                    if (sorted) {
                        Double score = r.zscore(k, member);
                        if (score != null) row(k, member, score);
                    } else if (r.sismember(k, member)) row(k, member);
                    return;
                }
                if (sorted && q.plan.low() != null) {
                    var range = Range.create(q.plan.low(), q.plan.high());
                    for (int start = 0; !full(); start += 128) {
                        check();
                        var page = r.zrangebyscoreWithScores(k, range, Limit.create(start, 128));
                        for (var entry : page) {
                            if (full()) break;
                            check();
                            row(k, entry.getValue(), entry.getScore());
                        }
                        if (page.size() < 128) break;
                    }
                    return;
                }
                ScanCursor cursor = ScanCursor.INITIAL;
                var visited = new HashSet<String>();
                var args = ScanArgs.Builder.limit(128);
                do {
                    check();
                    if (sorted) {
                        var page = r.zscan(k, cursor, args);
                        for (var entry : page.getValues()) {
                            if (full()) break;
                            check();
                            if (visited.add(entry.getValue()))
                                row(k, entry.getValue(), entry.getScore());
                        }
                        cursor = page;
                    } else {
                        var page = r.sscan(k, cursor, args);
                        for (String v : page.getValues()) {
                            if (full()) break;
                            check();
                            if (visited.add(v)) row(k, v);
                        }
                        cursor = page;
                    }
                } while (!cursor.isFinished() && !full());
            }
            case "redis_hashes" -> {
                if (!t.equals("hash")) return;
                if (field != null) {
                    String v = r.hget(k, field);
                    if (v != null) row(k, field, v);
                } else if (!q.plan.fields().isEmpty()) {
                    var fields = q.plan.fields();
                    for (int i = 0; i < fields.size() && !full(); i += 128) {
                        check();
                        var page = fields.subList(i, Math.min(i + 128, fields.size()));
                        for (var v : r.hmget(k, page.toArray(String[]::new))) {
                            if (full()) break;
                            check();
                            if (v.hasValue()) row(k, v.getKey(), v.getValue());
                        }
                    }
                } else {
                    ScanCursor cursor = ScanCursor.INITIAL;
                    var visited = new HashSet<String>();
                    do {
                        check();
                        var page = r.hscan(k, cursor, ScanArgs.Builder.limit(128));
                        for (var entry : page.getMap().entrySet()) {
                            if (full()) break;
                            check();
                            if (visited.add(entry.getKey()))
                                row(k, entry.getKey(), entry.getValue());
                        }
                        cursor = page;
                    } while (!cursor.isFinished() && !full());
                }
            }
        }
    }
}
