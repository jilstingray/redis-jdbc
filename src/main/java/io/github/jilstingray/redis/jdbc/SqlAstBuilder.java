package io.github.jilstingray.redis.jdbc;

import static io.github.jilstingray.redis.jdbc.Ast.*;
import static io.github.jilstingray.redis.jdbc.parser.RedisSqlParser.*;

import io.github.jilstingray.redis.jdbc.parser.*;

import org.antlr.v4.runtime.*;
import org.antlr.v4.runtime.misc.ParseCancellationException;

import java.sql.SQLSyntaxErrorException;
import java.util.*;

final class SqlAstBuilder extends RedisSqlBaseVisitor<Ast.Node> {
    private int parameter;
    private static final BaseErrorListener ERRORS =
            new BaseErrorListener() {
                @Override
                public void syntaxError(
                        Recognizer<?, ?> recognizer,
                        Object token,
                        int line,
                        int column,
                        String message,
                        RecognitionException cause) {
                    throw new ParseCancellationException(
                            "SQL line " + line + ", column " + (column + 1) + ": " + message);
                }
            };

    static Statement parse(String text) throws SQLSyntaxErrorException {
        var lexer = new RedisSqlLexer(CharStreams.fromString(text));
        lexer.removeErrorListeners();
        lexer.addErrorListener(ERRORS);
        var parser = new RedisSqlParser(new CommonTokenStream(lexer));
        parser.removeErrorListeners();
        parser.addErrorListener(ERRORS);
        try {
            return new SqlAstBuilder().visitStatement(parser.statement());
        } catch (ParseCancellationException e) {
            throw new SQLSyntaxErrorException(e.getMessage(), "42000", e);
        }
    }

    private static String id(IdContext ctx) {
        if (ctx == null) return null;
        String s = ctx.getText();
        if (ctx.QUOTED() == null) return s;
        String quote = s.substring(0, 1);
        return s.substring(1, s.length() - 1).replace(quote + quote, quote);
    }

    private static Source source(SourceContext s) {
        return new Source(id(s.catalog), id(s.tableName), id(s.alias));
    }

    private Expr expr(ParserRuleContext ctx) {
        return ctx == null ? null : (Expr) visit(ctx);
    }

    @Override
    public Statement visitStatement(StatementContext s) {
        if (s.query() != null) {
            var q = s.query();
            var items = new ArrayList<Item>();
            for (var i : q.item()) {
                if (i.expr() == null) items.add(new Item(new Column(id(i.id()), "*"), null));
                else items.add(new Item(expr(i.expr()), id(i.alias)));
            }
            Expr where = expr(q.filter);
            var groups = q.groups.stream().map(this::visitColumn).toList();
            Expr having = expr(q.having);
            var order =
                    q.ordering().stream()
                            .map(
                                    o ->
                                            new Order(
                                                    expr(o.expr()),
                                                    o.direction != null
                                                            && o.direction
                                                                    .getText()
                                                                    .equalsIgnoreCase("DESC")))
                            .toList();
            Expr first = expr(q.first), second = expr(q.second);
            return new Select(
                    source(q.source()),
                    where,
                    s.analyze != null
                            ? Explain.ANALYZE
                            : s.explain != null ? Explain.PLAN : Explain.NONE,
                    q.distinct != null,
                    List.copyOf(items),
                    groups,
                    having,
                    order,
                    second == null ? first : second,
                    second == null ? expr(q.skipRows) : first);
        }
        if (s.insertStmt() != null) {
            var i = s.insertStmt();
            return new Mutation(
                    source(i.source()),
                    null,
                    "insert",
                    i.column().stream().map(this::visitColumn).toList(),
                    i.atom().stream().map(this::expr).toList());
        }
        if (s.updateStmt() != null) {
            var u = s.updateStmt();
            Expr value = expr(u.atom());
            return new Mutation(
                    source(u.source()),
                    expr(u.expr()),
                    "update",
                    List.of(visitColumn(u.column())),
                    List.of(value));
        }
        var d = s.deleteStmt();
        return new Mutation(source(d.source()), expr(d.expr()), "delete", List.of(), List.of());
    }

    @Override
    public Column visitColumn(ColumnContext c) {
        return new Column(id(c.qualifier), id(c.name));
    }

    @Override
    public Expr visitAtom(AtomContext a) {
        String s = a.getText();
        if (s.equals("?")) return new Parameter(++parameter);
        if (a.STRING() != null)
            return new Literal(s.substring(1, s.length() - 1).replace("''", "'"), false);
        return new Literal(a.NUMBER() == null ? null : s, a.NUMBER() != null);
    }

    private Expr fold(ParserRuleContext c) {
        Expr result = (Expr) visit(c.getChild(0));
        for (int i = 1; i < c.getChildCount(); i += 2)
            result =
                    new Operation(
                            c.getChild(i).getText().toUpperCase(Locale.ROOT),
                            List.of(result, (Expr) visit(c.getChild(i + 1))));
        return result;
    }

    @Override
    public Expr visitExpr(ExprContext c) {
        return fold(c);
    }

    @Override
    public Expr visitConjunction(ConjunctionContext c) {
        return fold(c);
    }

    @Override
    public Expr visitSumExpr(SumExprContext c) {
        return fold(c);
    }

    @Override
    public Expr visitTerm(TermContext c) {
        return fold(c);
    }

    @Override
    public Expr visitPredicate(PredicateContext c) {
        if (c.kind == null) return fold(c);
        String op = c.kind.getText().toUpperCase(Locale.ROOT);
        return new Operation(
                c.neg == null ? op : "NOT " + op, c.sumExpr().stream().map(this::expr).toList());
    }

    @Override
    public Expr visitPrimary(PrimaryContext c) {
        if (c.column() != null) return visitColumn(c.column());
        if (c.atom() != null) return visitAtom(c.atom());
        if (c.id() != null) {
            List<Expr> args =
                    c.expr().isEmpty()
                            ? List.of(new Column(null, "*"))
                            : c.expr().stream().map(this::expr).toList();
            return new Call(id(c.id()).toUpperCase(Locale.ROOT), args);
        }
        if (c.getStart().getText().equals("(")) return expr(c.expr(0));
        return new Operation("CASE", c.expr().stream().map(this::expr).toList());
    }
}
