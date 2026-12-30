package io.github.jilstingray.redis.jdbc;

import static io.github.jilstingray.redis.jdbc.Ast.*;

import java.sql.*;
import java.util.*;
import java.util.function.Predicate;

/** A statement bound to one catalog and one immutable snapshot of JDBC parameters. */
final class Sql {
    final Map<Integer, Object> params;
    final String catalog, op;
    final Tables.Table table;
    final Source source;
    final Map<String, String> where = new HashMap<>(), changes = new HashMap<>();
    final Set<String> needed = new HashSet<>();
    final List<String> labels = new ArrayList<>();
    final List<Expressions.Bound> outputs = new ArrayList<>();
    final List<Expressions.Aggregate> aggregates = new ArrayList<>();
    final List<Integer> groups = new ArrayList<>();
    final List<Expressions.Bound> sort = new ArrayList<>();
    final List<Boolean> descending = new ArrayList<>();
    Predicate<Object[]> predicate = row -> true;
    Expressions.Bound having;
    int offset, limit;
    boolean distinct, editable = true;
    Explain explain = Explain.NONE;
    String pattern;
    Set<String> pointKeys;
    QueryPlanner.Plan plan;

    static SQLFeatureNotSupportedException unsupported(Object s) {
        return new SQLFeatureNotSupportedException("Unsupported Redis SQL: " + s, "0A000");
    }

    Sql(String sql, Map<Integer, Object> params, String catalog, int max) throws SQLException {
        this(SqlAstBuilder.parse(sql), params, catalog, max);
    }

    Sql(Ast.Statement statement, Map<Integer, Object> params, String catalog, int max)
            throws SQLException {
        this.params = Collections.unmodifiableMap(new HashMap<>(params));
        this.catalog = catalog;
        source = statement.source();
        if (source.catalog() != null && !source.catalog().equalsIgnoreCase(catalog))
            throw unsupported("cross-database access");
        table =
                Tables.ALL.stream()
                        .filter(t -> t.name().equalsIgnoreCase(source.table()))
                        .findFirst()
                        .orElseThrow(
                                () -> new SQLException("Unknown table " + source.table(), "42S02"));
        limit = max > 0 ? max : Integer.MAX_VALUE;
        if (statement instanceof Select s) {
            op = "read";
            select(s);
            plan = QueryPlanner.plan(this, s);
        } else {
            var m = (Mutation) statement;
            op = m.op();
            mutate(m);
        }
    }

    String field(Column c) throws SQLException {
        if (c.qualifier() != null
                && !c.qualifier()
                        .equalsIgnoreCase(source.alias() == null ? source.table() : source.alias()))
            throw unsupported("unknown qualifier " + c.qualifier());
        String f = c.name().toLowerCase(Locale.ROOT);
        if (!f.equals("*") && !table.fields().contains(f))
            throw new SQLException("Unknown column " + f, "42S22");
        return f;
    }

    Object parameter(Parameter p) throws SQLException {
        if (!params.containsKey(p.index()))
            throw new SQLException("Missing parameter " + p.index(), "07001");
        return params.get(p.index());
    }

    String value(Expr e) throws SQLException {
        Object v;
        if (e instanceof Parameter p) v = parameter(p);
        else if (e instanceof Literal l) v = l.text();
        else throw unsupported("literal or parameter required");
        if (v == null) throw new SQLException("NULL not allowed here", "22004");
        return v.toString();
    }

    private int number(Expr e) throws SQLException {
        try {
            int n = Integer.parseInt(value(e));
            if (n >= 0 && n <= 100000) return n;
        } catch (NumberFormatException ignored) {
            // Report the same error for out-of-range and malformed pagination.
        }
        throw unsupported("pagination");
    }

    private void mutate(Mutation m) throws SQLException {
        if (!Set.of("redis_keys", "redis_hashes", "redis_strings").contains(table.name()))
            throw unsupported("read-only virtual table");
        if (m.columns().size() != m.values().size()) throw unsupported("column count");
        for (int i = 0; i < m.columns().size(); i++) {
            String f = field(m.columns().get(i));
            if (op.equals("insert")
                    ? !table.fields().contains(f) || f.equals("ttl")
                    : !table.writable(f)) throw unsupported("write to " + f);
            if (changes.put(f, value(m.values().get(i))) != null)
                throw unsupported("duplicate column");
        }
        if (op.equals("insert")) {
            if (table.name().equals("redis_keys") || !changes.containsKey("value"))
                throw unsupported("INSERT requires value");
            for (String k : table.keys())
                if (changes.containsKey(k)) where.put(k, changes.remove(k));
        } else writeKeys(m.filter());
        if (!where.keySet().equals(new HashSet<>(table.keys())))
            throw unsupported("full primary key required");
    }

    private void writeKeys(Expr e) throws SQLException {
        if (e instanceof Operation o) {
            Expr left = o.args().get(0);
            if (o.op().equals("AND")) {
                writeKeys(left);
                writeKeys(o.args().get(1));
                return;
            }
            if (o.op().equals("=") && left instanceof Column c) {
                String k = field(c);
                if (table.keys().contains(k) && where.put(k, value(o.args().get(1))) == null)
                    return;
            }
        }
        throw unsupported("write requires primary key equality");
    }

    boolean grouped() {
        return !groups.isEmpty() || !aggregates.isEmpty();
    }

    private void select(Select s) throws SQLException {
        explain = s.explain();
        distinct = s.distinct();
        if (s.limit() != null) limit = Math.min(limit, number(s.limit()));
        if (s.offset() != null) offset = number(s.offset());
        var compiler = new Expressions(this);
        if (s.filter() != null) {
            var filter = compiler.compile(s.filter(), false);
            filter.requireBoolean();
            predicate = row -> Boolean.TRUE.equals(filter.eval(row, null));
        }
        for (Column c : s.groups()) {
            String f = field(c);
            groups.add(table.fields().indexOf(f));
            needed.add(f);
        }
        compiler.output = true;
        for (Item item : s.items()) {
            Expr e = item.expression();
            if (e instanceof Column c && field(c).equals("*")) {
                for (String f : table.fields()) {
                    outputs.add(compiler.compile(new Column(null, f), true));
                    labels.add(f);
                }
                continue;
            }
            outputs.add(compiler.compile(e, true));
            String label = item.alias();
            if (label != null || !(e instanceof Column)) editable = false;
            if (label == null) {
                if (e instanceof Column c) label = field(c);
                else if (e instanceof Call call && call.args().get(0) instanceof Column c)
                    label =
                            c.name().equals("*")
                                    ? "row_count"
                                    : call.name().toLowerCase(Locale.ROOT) + "_" + field(c);
                else label = "expr_" + outputs.size();
            }
            labels.add(label);
        }
        compiler.aliases = true;
        if (s.having() != null) {
            having = compiler.compile(s.having(), true);
            having.requireBoolean();
        }
        for (Order o : s.order()) {
            sort.add(compiler.compile(o.expression(), true));
            descending.add(o.descending());
        }
        if (having != null && !grouped()) throw unsupported("HAVING without grouping");
        if (grouped() && !groups.containsAll(compiler.freeColumns))
            throw unsupported("non-aggregate column outside GROUP BY");
        if (grouped() || distinct) editable = false;
    }
}
