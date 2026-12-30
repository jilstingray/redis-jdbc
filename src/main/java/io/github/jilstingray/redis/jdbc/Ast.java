package io.github.jilstingray.redis.jdbc;

import java.util.List;

/** Immutable syntax nodes. Parameter positions are assigned in source order, before planning. */
final class Ast {
    sealed interface Node {}

    sealed interface Statement extends Node {
        Source source();

        Expr filter();
    }

    record Source(String catalog, String table, String alias) {}

    enum Explain {
        NONE,
        PLAN,
        ANALYZE
    }

    record Select(
            Source source,
            Expr filter,
            Explain explain,
            boolean distinct,
            List<Item> items,
            List<Column> groups,
            Expr having,
            List<Order> order,
            Expr limit,
            Expr offset)
            implements Statement {}

    record Mutation(Source source, Expr filter, String op, List<Column> columns, List<Expr> values)
            implements Statement {}

    record Item(Expr expression, String alias) {}

    record Order(Expr expression, boolean descending) {}

    sealed interface Expr extends Node {}

    record Column(String qualifier, String name) implements Expr {}

    record Literal(String text, boolean numeric) implements Expr {}

    record Parameter(int index) implements Expr {}

    record Operation(String op, List<Expr> args) implements Expr {}

    record Call(String name, List<Expr> args) implements Expr {}
}
