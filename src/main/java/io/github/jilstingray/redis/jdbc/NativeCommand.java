package io.github.jilstingray.redis.jdbc;

import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandType;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

record NativeCommand(String name, List<String> args, boolean write) {
    private static final Set<String> READ =
            Set.of(
                    "PING",
                    "ECHO",
                    "DBSIZE",
                    "TYPE",
                    "EXISTS",
                    "TTL",
                    "PTTL",
                    "SCAN",
                    "HSCAN",
                    "SSCAN",
                    "ZSCAN",
                    "GET",
                    "MGET",
                    "STRLEN",
                    "GETRANGE",
                    "HGET",
                    "HMGET",
                    "HGETALL",
                    "HLEN",
                    "HEXISTS",
                    "HKEYS",
                    "HVALS",
                    "HSTRLEN",
                    "LLEN",
                    "LINDEX",
                    "LRANGE",
                    "SCARD",
                    "SMEMBERS",
                    "SISMEMBER",
                    "ZCARD",
                    "ZSCORE",
                    "ZRANGE",
                    "ZREVRANGE",
                    "ZCOUNT",
                    "XLEN");
    private static final Set<String> WRITE =
            Set.of(
                    "SET",
                    "SETEX",
                    "PSETEX",
                    "SETNX",
                    "MSET",
                    "MSETNX",
                    "APPEND",
                    "INCR",
                    "DECR",
                    "INCRBY",
                    "DECRBY",
                    "DEL",
                    "UNLINK",
                    "EXPIRE",
                    "PEXPIRE",
                    "PERSIST",
                    "RENAME",
                    "RENAMENX",
                    "HSET",
                    "HSETNX",
                    "HDEL",
                    "HINCRBY",
                    "LPUSH",
                    "RPUSH",
                    "LSET",
                    "LTRIM",
                    "LREM",
                    "LPOP",
                    "RPOP",
                    "SADD",
                    "SREM",
                    "ZADD",
                    "ZREM");
    private static final Pattern HEAD =
            Pattern.compile(
                    "\\G(?:\\s++|--[^\\r\\n]*|/\\*.*?\\*/)*+([a-zA-Z][a-zA-Z0-9]*)(?=\\s|;|$)",
                    Pattern.DOTALL);

    static boolean detect(String text) throws SQLException {
        var m = HEAD.matcher(text);
        if (!m.find()) return false;
        String word = m.group(1).toUpperCase(Locale.ROOT);
        if (word.equals("SELECT") && text.substring(m.end()).matches("\\s+[0-9]+\\s*;?\\s*"))
            throw Sql.unsupported("SELECT database; choose the database in the JDBC URL");
        return READ.contains(word) || WRITE.contains(word);
    }

    private static SQLException invalid() {
        return new SQLSyntaxErrorException("Invalid Redis arguments or multiple commands", "42000");
    }

    static NativeCommand parse(String text, Map<Integer, Object> params) throws SQLException {
        var head = HEAD.matcher(text);
        if (!head.find()) throw invalid();
        String name = head.group(1).toUpperCase(Locale.ROOT);
        if (!READ.contains(name) && !WRITE.contains(name)) throw invalid();
        List<String> args = new ArrayList<>();
        int parameter = 0;
        String tail = text.substring(head.end()).strip();
        for (int i = 0; i < tail.length(); ) {
            char c = tail.charAt(i);
            if (c == ';' && i == tail.length() - 1) break;
            if (c == '\n' || c == '\r' || c == ';') throw invalid();
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            char quote = c == '"' || c == '\'' ? c : 0;
            if (quote != 0) i++;
            StringBuilder value = new StringBuilder();
            while (i < tail.length()) {
                c = tail.charAt(i);
                if (quote == 0 ? Character.isWhitespace(c) || c == ';' : c == quote) break;
                if (quote == 0 && (c == '\'' || c == '"')) throw invalid();
                if (c == '\\' && quote != 0) {
                    if (++i == tail.length()) throw invalid();
                    c =
                            switch (tail.charAt(i)) {
                                case 'n' -> '\n';
                                case 't' -> '\t';
                                case 'r' -> '\r';
                                case '\\', '"', '\'' -> tail.charAt(i);
                                default -> throw invalid();
                            };
                }
                value.append(c);
                i++;
            }
            if (quote != 0) {
                if (i == tail.length()) throw invalid();
                i++;
                if (i < tail.length()
                        && !Character.isWhitespace(tail.charAt(i))
                        && tail.charAt(i) != ';') throw invalid();
            }
            String token = value.toString();
            if (quote == 0 && token.equals("?")) {
                Object bound = params.get(++parameter);
                if (bound == null)
                    throw new SQLException("Missing or null parameter " + parameter, "07001");
                token = bound.toString();
            }
            args.add(token);
            if (args.size() > 10000) throw invalid();
        }
        return new NativeCommand(name, List.copyOf(args), WRITE.contains(name));
    }

    private void require(int n) throws SQLException {
        if (args.size() != n) throw invalid();
    }

    private void checkSlots() throws SQLException {
        int stride =
                switch (name) {
                    case "MSET", "MSETNX" -> 2;
                    case "RENAME", "RENAMENX" -> 1;
                    default -> 0;
                };
        if (stride == 0) return;
        if (args.isEmpty() || args.size() % stride != 0 || stride == 1 && args.size() != 2)
            throw invalid();
        int slot = SlotHash.getSlot(args.get(0).getBytes(StandardCharsets.UTF_8));
        for (int i = stride; i < args.size(); i += stride)
            if (SlotHash.getSlot(args.get(i).getBytes(StandardCharsets.UTF_8)) != slot)
                throw new SQLException(
                        "CROSSSLOT " + name + " requires keys in the same slot; use a shared {tag}",
                        "0A000");
    }

    ResultSet execute(RedisAccess access, int max) throws SQLException {
        var r = access.sync;
        if (access.cluster()) checkSlots();
        var codec = new RedisDriver.TextCodec();
        var wire = new CommandArgs<String, String>(codec);
        // Cluster routing needs the first key explicitly tagged, even for raw dispatch.
        for (int i = 0; i < args.size(); i++) {
            if (i == 0 && !name.equals("ECHO") && !name.equals("PING") && !name.equals("SCAN"))
                wire.addKey(args.get(i));
            else wire.addValue(args.get(i));
        }
        var type = CommandType.valueOf(name);
        var out = new Output(max);
        switch (name) {
            case "DBSIZE", "DEL", "UNLINK", "EXISTS" -> {
                if (name.equals("DBSIZE")) require(0);
                else if (args.isEmpty()) throw invalid();
                String[] keys = args.toArray(String[]::new);
                Long value =
                        switch (name) {
                            case "DBSIZE" -> r.dbsize();
                            case "DEL" -> r.del(keys);
                            case "UNLINK" -> r.unlink(keys);
                            default -> r.exists(keys);
                        };
                out.scalarType = Types.BIGINT;
                out.add(value);
            }
            case "MGET", "HMGET" -> {
                boolean hash = name.equals("HMGET");
                if (args.size() <= (hash ? 1 : 0)) throw invalid();
                var values =
                        hash
                                ? r.hmget(
                                        args.get(0),
                                        args.subList(1, args.size()).toArray(String[]::new))
                                : r.mget(args.toArray(String[]::new));
                out.fields = List.of(hash ? "field_name" : "key_name", "value");
                for (var v : values) out.add(v.getKey(), v.getValueOrElse(null));
            }
            case "HGETALL" -> {
                require(1);
                out.fields = List.of("field_name", "value");
                for (var e : r.hgetall(args.get(0)).entrySet()) out.add(e.getKey(), e.getValue());
            }
            case "HKEYS", "HVALS", "SMEMBERS", "LRANGE" -> {
                require(name.equals("LRANGE") ? 3 : 1);
                String k = args.get(0);
                Collection<String> values =
                        switch (name) {
                            case "HKEYS" -> r.hkeys(k);
                            case "HVALS" -> r.hvals(k);
                            case "SMEMBERS" -> r.smembers(k);
                            default -> r.lrange(
                                    k, Long.parseLong(args.get(1)), Long.parseLong(args.get(2)));
                        };
                for (String v : values) out.add(v);
            }
            case "ZRANGE", "ZREVRANGE" -> {
                boolean scores = args.size() == 4 && args.get(3).equalsIgnoreCase("WITHSCORES");
                require(scores ? 4 : 3);
                long start = Long.parseLong(args.get(1)), end = Long.parseLong(args.get(2));
                var values =
                        name.equals("ZRANGE")
                                ? r.zrangeWithScores(args.get(0), start, end)
                                : r.zrevrangeWithScores(args.get(0), start, end);
                out.fields = scores ? List.of("member", "score") : List.of("member");
                for (var v : values) {
                    if (scores) out.add(v.getValue(), v.getScore());
                    else out.add(v.getValue());
                }
            }
            case "SCAN", "SSCAN", "HSCAN", "ZSCAN" -> scan(access, out);
            case "ZSCORE" -> {
                require(2);
                out.scalarType = Types.DOUBLE;
                out.add(r.zscore(args.get(0), args.get(1)));
            }
            case "GET", "GETRANGE", "HGET", "LINDEX", "ECHO", "LPOP", "RPOP" -> {
                if (name.endsWith("POP")) require(1);
                out.add(r.dispatch(type, new ValueOutput<>(codec), wire));
            }
            case "PING", "TYPE", "SET", "SETEX", "PSETEX", "MSET", "RENAME", "LSET", "LTRIM" -> {
                if (name.equals("PING")) require(0);
                if (name.equals("SET")) {
                    for (int i = 2; i < args.size(); i++)
                        if (args.get(i).equalsIgnoreCase("GET")) throw invalid();
                }
                out.add(r.dispatch(type, new StatusOutput<>(codec), wire));
            }
            default -> {
                if (name.equals("ZADD")) {
                    for (int i = 1; i < args.size(); i++) {
                        String option = args.get(i).toUpperCase(Locale.ROOT);
                        if (option.equals("INCR")) throw invalid();
                        if (!Set.of("NX", "XX", "LT", "GT", "CH").contains(option)) break;
                    }
                }
                out.scalarType = Types.BIGINT;
                out.add(r.dispatch(type, new IntegerOutput<>(codec), wire));
            }
        }
        return out.result();
    }

    private void scan(RedisAccess access, Output out) throws SQLException {
        var r = access.sync;
        int pos = name.equals("SCAN") ? 0 : 1;
        if (args.size() <= pos || (args.size() - pos) % 2 != 1 || !args.get(pos).matches("[0-9]+"))
            throw invalid();
        ScanCursor cursor = ScanCursor.of(args.get(pos));
        var options = new ScanArgs();
        for (int i = pos + 1; i < args.size(); i += 2) {
            String value = args.get(i + 1);
            switch (args.get(i).toUpperCase(Locale.ROOT)) {
                case "MATCH" -> options.match(value);
                case "COUNT" -> {
                    int n = Integer.parseInt(value);
                    if (n < 1 || n > 10000) throw invalid();
                    options.limit(n);
                }
                default -> throw invalid();
            }
        }
        String key = args.get(0);
        switch (name) {
            case "SCAN" -> {
                List<String> keys = new ArrayList<>();
                String next = access.scan(key, options, keys, out.max);
                out.page(ScanCursor.of(next), keys.size(), "key_name");
                for (String v : keys) out.add(next, v);
            }
            case "SSCAN" -> {
                var page = r.sscan(key, cursor, options);
                out.page(page, page.getValues().size(), "member");
                for (String v : page.getValues()) out.add(page.getCursor(), v);
            }
            case "HSCAN" -> {
                var page = r.hscan(key, cursor, options);
                out.page(page, page.getMap().size(), "field_name", "value");
                for (var e : page.getMap().entrySet())
                    out.add(page.getCursor(), e.getKey(), e.getValue());
            }
            case "ZSCAN" -> {
                var page = r.zscan(key, cursor, options);
                out.page(page, page.getValues().size(), "member", "score");
                for (var e : page.getValues())
                    out.add(page.getCursor(), e.getValue(), e.getScore());
            }
        }
    }

    private static final class Output {
        final int max;
        final List<Object[]> rows = new ArrayList<>();
        List<String> fields = List.of("value");
        int scalarType = Types.VARCHAR;
        long bytes;

        Output(int max) {
            this.max = max;
        }

        void page(ScanCursor page, int size, String... columns) throws SQLException {
            if (max > 0 && size > max)
                throw new SQLException("Scan page exceeds maxRows; reduce COUNT or raise maxRows");
            fields = new ArrayList<>(List.of("next_cursor"));
            fields.addAll(Arrays.asList(columns));
            if (size == 0) {
                Object[] empty = new Object[fields.size()];
                empty[0] = page.getCursor();
                add(empty);
            }
        }

        void add(Object... row) throws SQLException {
            if (max > 0 && rows.size() >= max) return;
            if (rows.size() >= 10000) throw new SQLException("Result exceeds 10000 rows");
            for (Object v : row)
                if (v instanceof String s) bytes += s.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > 32L * 1024 * 1024) throw new SQLException("Result exceeds 32 MiB");
            rows.add(row);
        }

        ResultSet result() throws SQLException {
            var types =
                    fields.size() == 1
                            ? List.of(scalarType)
                            : fields.stream().map(Tables::type).toList();
            return Tables.rows("", null, fields, rows, types, fields);
        }
    }
}
