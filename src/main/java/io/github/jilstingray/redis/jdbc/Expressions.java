package io.github.jilstingray.redis.jdbc;

import static io.github.jilstingray.redis.jdbc.Ast.*;

import static java.sql.Types.*;

import java.sql.SQLException;
import java.util.*;
import java.util.function.BiFunction;

/** Bind names, types and aggregate slots once per execution. NULL uses SQL three-valued logic. */
final class Expressions {
    record Bound(int type, BiFunction<Object[], Object[], Object> evaluate) {
        Object eval(Object[] row, Object[] totals) {
            return evaluate.apply(row, totals);
        }

        void requireBoolean() throws SQLException {
            if (type != BOOLEAN && type != NULL)
                throw Sql.unsupported("boolean expression required");
        }
    }

    record Aggregate(String name, Bound input, int type) {}

    private final Sql q;
    final Set<Integer> freeColumns = new HashSet<>();
    boolean output, aliases;

    Expressions(Sql q) {
        this.q = q;
    }

    static int compare(Object a, Object b) {
        if (a == b) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        if (a instanceof Number || b instanceof Number) {
            if (a instanceof Long x && b instanceof Long y) return x.compareTo(y);
            return Double.compare(
                    Double.parseDouble(a.toString()), Double.parseDouble(b.toString()));
        }
        return a.toString().compareTo(b.toString());
    }

    private static Bound constant(Object v) {
        int type =
                v == null
                        ? NULL
                        : v instanceof Double
                                        || v instanceof Float
                                        || v instanceof java.math.BigDecimal
                                ? DOUBLE
                                : v instanceof Number
                                        ? BIGINT
                                        : v instanceof Boolean ? BOOLEAN : VARCHAR;
        if (type == BIGINT) {
            long n = ((Number) v).longValue();
            return new Bound(type, (r, t) -> n);
        }
        if (type == DOUBLE) {
            double n = ((Number) v).doubleValue();
            return new Bound(type, (r, t) -> n);
        }
        return new Bound(type, (r, t) -> v);
    }

    Bound compile(Expr e, boolean allowAggregate) throws SQLException {
        if (e instanceof Parameter p) return constant(q.parameter(p));
        if (e instanceof Literal l) {
            if (!l.numeric()) return constant(l.text());
            try {
                if (l.text().matches("[+-]?[0-9]+")) return constant(Long.parseLong(l.text()));
                return constant(Double.parseDouble(l.text()));
            } catch (NumberFormatException ex) {
                throw new SQLException("Numeric literal out of range", "22003", ex);
            }
        }
        if (e instanceof Column c) {
            if (aliases && allowAggregate && c.qualifier() == null) {
                for (int i = 0; i < q.labels.size(); i++)
                    if (c.name().equalsIgnoreCase(q.labels.get(i))) return q.outputs.get(i);
            }
            String f = q.field(c);
            int i = q.table.fields().indexOf(f);
            if (i < 0) throw Sql.unsupported("*");
            q.needed.add(f);
            if (output && allowAggregate) freeColumns.add(i);
            return new Bound(Tables.type(f), (row, t) -> row[i]);
        }
        if (e instanceof Call call) {
            String name = call.name();
            if (Set.of("MIN", "MAX", "SUM", "AVG", "COUNT").contains(name)) {
                if (!allowAggregate || call.args().size() != 1) throw Sql.unsupported(name);
                Expr arg = call.args().get(0);
                boolean star = arg instanceof Column c && c.name().equals("*");
                if (star && !name.equals("COUNT")) throw Sql.unsupported(name);
                Bound input = star ? constant(1L) : compile(arg, false);
                if ((name.equals("SUM") || name.equals("AVG")) && !numeric(input.type))
                    throw Sql.unsupported("numeric aggregate required");
                int type = name.equals("COUNT") ? BIGINT : name.equals("AVG") ? DOUBLE : input.type;
                int slot = q.aggregates.size();
                q.aggregates.add(new Aggregate(name, input, type));
                return new Bound(type, (row, t) -> t[slot]);
            }
            if (Set.of("TTL", "TYPE").contains(name)
                    && call.args().size() == 1
                    && call.args().get(0) instanceof Column key
                    && q.field(key).equals("key_name"))
                return compile(
                        new Column(null, name.equals("TTL") ? "ttl" : "key_type"), allowAggregate);
            return function(name, bind(call.args(), allowAggregate));
        }
        var op = (Operation) e;
        var args = bind(op.args(), allowAggregate);
        Bound left = args.get(0);
        switch (op.op()) {
            case "CASE" -> {
                int type = NULL;
                for (int i = 0; i < args.size(); i++) {
                    if (i % 2 == 0 && i + 1 < args.size()) args.get(i).requireBoolean();
                    else type = common(type, args.get(i).type);
                }
                int resultType = type;
                return new Bound(
                        type,
                        (r, t) -> {
                            for (int i = 0; i < args.size(); i += 2) {
                                if (i + 1 == args.size())
                                    return cast(args.get(i).eval(r, t), resultType);
                                if (Boolean.TRUE.equals(args.get(i).eval(r, t)))
                                    return cast(args.get(i + 1).eval(r, t), resultType);
                            }
                            return null;
                        });
            }
            case "AND", "OR" -> {
                left.requireBoolean();
                args.get(1).requireBoolean();
                boolean decisive = op.op().equals("OR");
                return new Bound(
                        BOOLEAN,
                        (r, t) -> {
                            Object a = left.eval(r, t);
                            if (Boolean.valueOf(decisive).equals(a)) return decisive;
                            Object b = args.get(1).eval(r, t);
                            if (Boolean.valueOf(decisive).equals(b)) return decisive;
                            if (a == null || b == null) return null;
                            return !decisive;
                        });
            }
            case "+", "-", "*", "/", "%" -> {
                Bound right = args.get(1);
                if (!numeric(left.type) || !numeric(right.type))
                    throw Sql.unsupported("numeric operands required");
                int type =
                        op.op().equals("/") || left.type == DOUBLE || right.type == DOUBLE
                                ? DOUBLE
                                : BIGINT;
                return new Bound(
                        type,
                        (r, t) ->
                                arithmetic(
                                        op.op(),
                                        type,
                                        (Number) left.eval(r, t),
                                        (Number) right.eval(r, t)));
            }
            default -> {
                // A Redis text key bound via setInt still denotes its textual representation.
                if (op.args().get(0) instanceof Column && left.type == VARCHAR) {
                    for (int i = 1; i < args.size(); i++) {
                        Expr other = op.args().get(i);
                        if (other instanceof Parameter || other instanceof Literal) {
                            Object v =
                                    other instanceof Parameter p
                                            ? q.parameter(p)
                                            : ((Literal) other).text();
                            args.set(i, constant(v == null ? null : v.toString()));
                        }
                    }
                }
                if (left.type == VARCHAR
                        && op.args().subList(1, args.size()).stream()
                                .allMatch(
                                        arg ->
                                                arg instanceof Parameter
                                                        || arg instanceof Literal)) {
                    if (op.op().equals("IN") || op.op().equals("NOT IN")) {
                        var values = new HashSet<Object>();
                        for (int i = 1; i < args.size(); i++)
                            values.add(args.get(i).eval(null, null));
                        return new Bound(
                                BOOLEAN,
                                (r, t) -> {
                                    Object v = left.eval(r, t);
                                    if (v == null || !values.contains(v) && values.contains(null))
                                        return null;
                                    return values.contains(v) == op.op().equals("IN");
                                });
                    }
                    if (op.op().endsWith("LIKE")) {
                        Object text = args.get(1).eval(null, null);
                        if (text == null) return new Bound(BOOLEAN, (r, t) -> null);
                        int[] pattern = text.toString().codePoints().toArray();
                        return new Bound(
                                BOOLEAN,
                                (r, t) -> {
                                    Object v = left.eval(r, t);
                                    if (v == null) return null;
                                    return Engine.matches(pattern, v.toString())
                                            == op.op().equals("LIKE");
                                });
                    }
                }
                return new Bound(BOOLEAN, (r, t) -> test(op.op(), args, r, t));
            }
        }
    }

    private List<Bound> bind(List<Expr> expressions, boolean allow) throws SQLException {
        List<Bound> bound = new ArrayList<>();
        for (Expr expr : expressions) bound.add(compile(expr, allow));
        return bound;
    }

    private static boolean numeric(int type) {
        return type == BIGINT || type == DOUBLE || type == NULL;
    }

    private static int common(int a, int b) throws SQLException {
        if (a == NULL || a == b) return b;
        if (b == NULL) return a;
        if (numeric(a) && numeric(b)) return DOUBLE;
        throw Sql.unsupported("incompatible result types");
    }

    private static Object cast(Object value, int type) {
        if (value instanceof Number n && type == DOUBLE) return n.doubleValue();
        return value;
    }

    private static Object functionValue(String name, String s) {
        return switch (name) {
            case "UPPER" -> s.toUpperCase(Locale.ROOT);
            case "LOWER" -> s.toLowerCase(Locale.ROOT);
            case "TRIM" -> s.strip();
            case "LENGTH" -> (long) s.codePointCount(0, s.length());
            default -> throw new IllegalArgumentException(name);
        };
    }

    private static Bound function(String name, List<Bound> args) throws SQLException {
        if (name.equals("COALESCE")) {
            int type = NULL;
            for (Bound a : args) type = common(type, a.type);
            int resultType = type;
            return new Bound(
                    type,
                    (r, t) -> {
                        for (Bound a : args) {
                            Object v = a.eval(r, t);
                            if (v != null) return cast(v, resultType);
                        }
                        return null;
                    });
        }
        if (name.equals("CONCAT"))
            return new Bound(
                    VARCHAR,
                    (r, t) -> {
                        var text = new StringBuilder();
                        for (Bound a : args) {
                            Object v = a.eval(r, t);
                            if (v == null) return null;
                            text.append(v);
                        }
                        return text.toString();
                    });
        if (args.size() != 1 || !Set.of("LOWER", "UPPER", "LENGTH", "TRIM").contains(name))
            throw Sql.unsupported("function " + name);
        return new Bound(
                name.equals("LENGTH") ? BIGINT : VARCHAR,
                (r, t) -> {
                    Object v = args.get(0).eval(r, t);
                    return v == null ? null : functionValue(name, v.toString());
                });
    }

    private static Object arithmetic(String op, int type, Number a, Number b) {
        if (a == null || b == null) return null;
        if ((op.equals("/") || op.equals("%")) && b.doubleValue() == 0)
            throw new ArithmeticException("division by zero");
        if (type == BIGINT) {
            long x = a.longValue(), y = b.longValue();
            return switch (op) {
                case "+" -> Math.addExact(x, y);
                case "-" -> Math.subtractExact(x, y);
                case "*" -> Math.multiplyExact(x, y);
                default -> x % y;
            };
        }
        double x = a.doubleValue(), y = b.doubleValue();
        return switch (op) {
            case "+" -> x + y;
            case "-" -> x - y;
            case "*" -> x * y;
            case "/" -> x / y;
            default -> x % y;
        };
    }

    private static Boolean test(String op, List<Bound> args, Object[] row, Object[] totals) {
        Object a = args.get(0).eval(row, totals);
        if (op.equals("IS")) return a == null;
        if (op.equals("NOT IS")) return a != null;
        if (a == null) return null;
        boolean neg = op.startsWith("NOT ");
        if (op.endsWith(" IN") || op.equals("IN")) {
            boolean unknown = false;
            for (int i = 1; i < args.size(); i++) {
                Object item = args.get(i).eval(row, totals);
                if (item == null) unknown = true;
                else if (compare(a, item) == 0) return !neg;
            }
            if (unknown) return null;
            return neg;
        }
        Object b = args.get(1).eval(row, totals);
        if (op.endsWith("BETWEEN")) {
            Object c = args.get(2).eval(row, totals);
            if (b != null && compare(a, b) < 0 || c != null && compare(a, c) > 0) return neg;
            if (b == null || c == null) return null;
            return !neg;
        }
        if (b == null) return null;
        if (op.endsWith("LIKE"))
            return Engine.matches(b.toString().codePoints().toArray(), a.toString()) != neg;
        int cmp = compare(a, b);
        return switch (op) {
            case "=" -> cmp == 0;
            case "!=", "<>" -> cmp != 0;
            case "<" -> cmp < 0;
            case "<=" -> cmp <= 0;
            case ">" -> cmp > 0;
            case ">=" -> cmp >= 0;
            default -> throw new IllegalArgumentException(op);
        };
    }
}
