package io.github.jilstingray.redis.jdbc;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

import javax.sql.rowset.CachedRowSet;

/** Stream rows into bounded results or per-group accumulators. */
final class QueryResults {
    private final Sql q;
    private final List<Result> data = new ArrayList<>();
    private final Set<List<Object>> unique = new HashSet<>();
    private final Map<List<Object>, Group> groups = new LinkedHashMap<>();
    private long bytes;
    private int seen;
    private long examined, matched;

    private record Result(Object[] values, Object[] sort) {}

    QueryResults(Sql q) {
        this.q = q;
        if (q.grouped() && q.groups.isEmpty())
            groups.put(List.of(), new Group(new Object[q.table.fields().size()]));
    }

    boolean full() {
        return q.limit == 0 || !q.grouped() && q.sort.isEmpty() && data.size() >= q.limit;
    }

    private void budget(Object[] values) throws SQLException {
        for (Object v : values)
            if (v instanceof String s) bytes += s.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > 32L * 1024 * 1024) throw new SQLException("Result exceeds 32 MiB");
    }

    private final class Group {
        final Object[] row;
        final Object[] totals = new Object[q.aggregates.size()];
        final long[] counts = new long[totals.length];

        Group(Object[] row) {
            this.row = row;
        }

        void accumulate(Object[] values) throws SQLException {
            for (int i = 0; i < totals.length; i++) {
                var agg = q.aggregates.get(i);
                Object v = agg.input().eval(values, null);
                if (v == null) continue;
                counts[i]++;
                switch (agg.name()) {
                    case "MIN", "MAX" -> {
                        if (totals[i] == null
                                || (agg.name().equals("MIN")
                                        ? Expressions.compare(v, totals[i]) < 0
                                        : Expressions.compare(v, totals[i]) > 0)) {
                            if (totals[i] instanceof String old)
                                bytes -= old.getBytes(StandardCharsets.UTF_8).length;
                            budget(new Object[] {v});
                            totals[i] = v;
                        }
                    }
                    case "SUM", "AVG" -> {
                        if (agg.type() == Types.BIGINT)
                            totals[i] =
                                    Math.addExact(
                                            totals[i] == null ? 0L : (Long) totals[i],
                                            ((Number) v).longValue());
                        else
                            totals[i] =
                                    (totals[i] == null ? 0.0 : (Double) totals[i])
                                            + ((Number) v).doubleValue();
                    }
                }
            }
        }

        void emit() throws SQLException {
            for (int i = 0; i < totals.length; i++) {
                String name = q.aggregates.get(i).name();
                if (name.equals("COUNT")) totals[i] = counts[i];
                if (name.equals("AVG") && counts[i] > 0) totals[i] = (Double) totals[i] / counts[i];
            }
            if (q.having == null || Boolean.TRUE.equals(q.having.eval(row, totals)))
                project(row, totals);
        }
    }

    long examined() {
        return examined;
    }

    long matched() {
        return matched;
    }

    void count(long n) {
        // The server supplies the exact cardinality without materializing rows.
        matched = n;
        groups.get(List.of()).counts[0] = n;
    }

    void add(Object[] row) throws SQLException {
        examined++;
        if (!q.predicate.test(row)) return;
        matched++;
        if (!q.grouped()) {
            project(row, null);
            return;
        }
        List<Object> key = q.groups.stream().map(i -> row[i]).toList();
        Group group = groups.get(key);
        if (group == null) {
            if (groups.size() >= 10000) throw new SQLException("Too many groups");
            budget(row);
            group = new Group(row);
            groups.put(key, group);
        }
        group.accumulate(row);
    }

    private void project(Object[] row, Object[] totals) throws SQLException {
        Object[] values = q.outputs.stream().map(a -> a.eval(row, totals)).toArray();
        if (q.distinct) {
            if (!unique.add(Arrays.asList(values))) return;
            if (unique.size() > 10000) throw new SQLException("Too many distinct values");
            budget(values);
        }
        if (q.sort.isEmpty() && (seen++ < q.offset || data.size() >= q.limit)) return;
        if (data.size() >= 10000) throw new SQLException("Result exceeds 10000 rows");
        Object[] sort = q.sort.stream().map(a -> a.eval(row, totals)).toArray();
        if (!q.distinct) budget(values);
        budget(sort);
        data.add(new Result(values, sort));
    }

    CachedRowSet finish() throws SQLException {
        for (Group group : groups.values()) group.emit();
        boolean ranked = q.plan.operation() == QueryPlanner.Access.RANK_RANGE;
        if (!ranked && !q.sort.isEmpty())
            data.sort(
                    (a, b) -> {
                        for (int i = 0; i < a.sort.length; i++) {
                            int cmp = Expressions.compare(a.sort[i], b.sort[i]);
                            if (cmp != 0) return q.descending.get(i) ? -cmp : cmp;
                        }
                        return 0;
                    });
        var rows =
                data.stream()
                        .skip(q.sort.isEmpty() || ranked ? 0 : q.offset)
                        .limit(q.limit)
                        .map(Result::values)
                        .toList();
        return Tables.rows(
                q.catalog,
                q.editable ? q.table : null,
                q.labels,
                rows,
                q.outputs.stream().map(Expressions.Bound::type).toList(),
                q.labels);
    }
}
