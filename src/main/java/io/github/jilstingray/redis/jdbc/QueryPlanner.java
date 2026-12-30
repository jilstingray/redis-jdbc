package io.github.jilstingray.redis.jdbc;

import static io.github.jilstingray.redis.jdbc.Ast.*;

import java.sql.*;
import java.util.*;

/** Only extract necessary conjuncts. OR branches must never narrow the source independently. */
final class QueryPlanner {
    enum Access {
        CARDINALITY,
        RANK_RANGE,
        MULTI_GET,
        KEY_LOOKUP,
        KEY_SCAN,
        KEY_LIST
    }

    record Plan(Access operation, String command, List<String> fields, Double low, Double high) {
        String processing(Sql q) {
            List<String> steps = new ArrayList<>();
            if (q.grouped()) steps.add("aggregate");
            if (q.distinct) steps.add("distinct");
            if (!q.sort.isEmpty())
                steps.add(operation == Access.RANK_RANGE ? "rank order" : "sort");
            if (q.offset > 0) steps.add("offset " + q.offset);
            if (q.limit != Integer.MAX_VALUE) steps.add("limit " + q.limit);
            return String.join(", ", steps);
        }
    }

    private static void flatten(Expr e, List<Expr> parts) {
        if (e instanceof Operation o && o.op().equals("AND")) {
            for (Expr arg : o.args()) flatten(arg, parts);
        } else if (e != null) parts.add(e);
    }

    private static String literal(Sql q, Expr e) throws SQLException {
        if (e instanceof Literal l) return l.text();
        if (e instanceof Parameter p) return Objects.toString(q.parameter(p), null);
        return null;
    }

    static Plan plan(Sql q, Select s) throws SQLException {
        var parts = new ArrayList<Expr>();
        flatten(s.filter(), parts);
        List<String> fields = List.of();
        Double low = null, high = null;
        for (Expr e : parts) {
            if (!(e instanceof Operation o)
                    || !(o.args().get(0) instanceof Column c)
                    || o.args().size() < 2) continue;
            String f = q.field(c);
            String v = literal(q, o.args().get(1));
            if (v == null) continue;
            if (o.op().equals("=") && q.table.keys().contains(f)) {
                if (!f.equals("item_index") || v.matches("[+-]?[0-9]+")) q.where.put(f, v);
            }
            if (o.op().equals("LIKE") && f.equals("key_name")) q.pattern = v;
            if (o.op().equals("IN")) {
                Set<String> values = new LinkedHashSet<>();
                for (int i = 1; i < o.args().size(); i++) {
                    String item = literal(q, o.args().get(i));
                    if (item == null) {
                        values.clear();
                        break;
                    }
                    values.add(item);
                }
                if (!values.isEmpty() && f.equals("key_name")) q.pointKeys = values;
                if (!values.isEmpty() && f.equals("field_name")) fields = List.copyOf(values);
            }
            if (f.equals("score") && o.op().equals("BETWEEN")) {
                String end = literal(q, o.args().get(2));
                if (end != null) {
                    try {
                        low = Double.valueOf(v);
                        high = Double.valueOf(end);
                    } catch (NumberFormatException ex) {
                        throw new SQLException("Invalid score range", "22018", ex);
                    }
                }
            }
        }
        String table = q.table.name();
        boolean exact = q.where.containsKey("key_name");
        boolean onlyKey = exact && parts.size() == 1;
        String cardinality =
                switch (table) {
                    case "redis_hashes" -> "HLEN";
                    case "redis_lists" -> "LLEN";
                    case "redis_sets" -> "SCARD";
                    case "redis_zsets" -> "ZCARD";
                    default -> null;
                };
        if (onlyKey
                && cardinality != null
                && s.items().size() == 1
                && s.groups().isEmpty()
                && s.having() == null
                && s.order().isEmpty()
                && s.items().get(0).expression() instanceof Call call
                && call.name().equals("COUNT")
                && call.args().get(0) instanceof Column col
                && col.name().equals("*"))
            return new Plan(Access.CARDINALITY, cardinality, fields, null, null);
        if (onlyKey
                && table.equals("redis_zsets")
                && !q.grouped()
                && !s.distinct()
                && s.order().size() == 1
                && s.order().get(0).expression() instanceof Column col
                && col.name().equalsIgnoreCase("score")
                && q.limit > 0
                && q.limit <= 10000
                && s.items().stream().noneMatch(i -> "score".equalsIgnoreCase(i.alias())))
            return new Plan(
                    Access.RANK_RANGE,
                    q.descending.get(0) ? "ZREVRANGE" : "ZRANGE",
                    fields,
                    null,
                    null);
        if (!exact && q.pointKeys != null && table.equals("redis_strings"))
            return new Plan(
                    Access.MULTI_GET,
                    q.needed.contains("ttl") ? "MGET + TTL (pipeline)" : "MGET",
                    fields,
                    null,
                    null);
        String access =
                switch (table) {
                    case "redis_strings" -> q.needed.contains("value") ? "GET" : "TYPE";
                    case "redis_hashes" -> q.where.containsKey("field_name")
                            ? "HGET"
                            : fields.isEmpty() ? "HSCAN" : "HMGET";
                    case "redis_lists" -> q.where.containsKey("item_index") ? "LINDEX" : "LRANGE";
                    case "redis_sets" -> q.where.containsKey("member") ? "SISMEMBER" : "SSCAN";
                    case "redis_zsets" -> q.where.containsKey("member")
                            ? "ZSCORE"
                            : low == null ? "ZSCAN" : "ZRANGEBYSCORE";
                    default -> "TYPE";
                };
        String prefix = exact || q.pointKeys != null ? "" : "SCAN + ";
        return new Plan(
                exact ? Access.KEY_LOOKUP : q.pointKeys == null ? Access.KEY_SCAN : Access.KEY_LIST,
                prefix + access,
                fields,
                low,
                high);
    }
}
