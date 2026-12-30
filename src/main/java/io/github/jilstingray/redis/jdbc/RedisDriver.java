package io.github.jilstingray.redis.jdbc;

import java.lang.reflect.*;
import java.sql.*;
import java.util.*;
import java.util.logging.Logger;

public final class RedisDriver implements Driver {

    static {
        try {
            DriverManager.registerDriver(new RedisDriver());
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public boolean acceptsURL(String url) {
        return RedisEndpoint.modeOf(url) != null;
    }

    public int getMajorVersion() {
        return 0;
    }

    public int getMinorVersion() {
        return 1;
    }

    public boolean jdbcCompliant() {
        return false;
    }

    public Logger getParentLogger() {
        return Logger.getLogger("io.github.jilstingray.redis.jdbc");
    }

    public DriverPropertyInfo[] getPropertyInfo(String url, Properties p) {
        var syntax =
                new DriverPropertyInfo(
                        "syntax", p == null ? "auto" : p.getProperty("syntax", "auto"));
        syntax.choices = new String[] {"auto", "sql"};
        var readOnly =
                new DriverPropertyInfo(
                        "readOnly", p == null ? "false" : p.getProperty("readOnly", "false"));
        readOnly.choices = new String[] {"true", "false"};
        var properties = new ArrayList<>(List.of(syntax, readOnly));
        var mode = RedisEndpoint.modeOf(url);
        if (mode != RedisEndpoint.Mode.DIRECT) {
            var readFrom =
                    new DriverPropertyInfo(
                            "readFrom", p == null ? "master" : p.getProperty("readFrom", "master"));
            readFrom.choices =
                    new String[] {"master", "masterPreferred", "replica", "replicaPreferred"};
            properties.add(readFrom);
        }
        if (mode == RedisEndpoint.Mode.SENTINEL || mode == null) {
            properties.add(
                    new DriverPropertyInfo("master", p == null ? null : p.getProperty("master")));
            properties.add(
                    new DriverPropertyInfo(
                            "sentinelUser", p == null ? null : p.getProperty("sentinelUser")));
            properties.add(new DriverPropertyInfo("sentinelPassword", null));
        }
        return properties.toArray(DriverPropertyInfo[]::new);
    }

    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) return null;

        if (info == null) info = new Properties();
        String syntax = info.getProperty("syntax", "auto");
        if (!syntax.equalsIgnoreCase("auto") && !syntax.equalsIgnoreCase("sql"))
            throw new SQLException("Expected syntax=auto or sql", "08001");
        String readOnly = info.getProperty("readOnly", "false");
        if (!readOnly.equalsIgnoreCase("true") && !readOnly.equalsIgnoreCase("false"))
            throw new SQLException("Expected readOnly=true or false", "08001");
        var endpoint = RedisEndpoint.parse(url, info);
        var access = RedisAccess.open(endpoint, info);
        try {
            return new Session(
                            access,
                            url,
                            "db" + endpoint.database(),
                            info.getProperty("user", ""),
                            syntax.equalsIgnoreCase("auto"),
                            Boolean.parseBoolean(readOnly))
                    .proxy(Connection.class);
        } catch (RuntimeException e) {
            access.close();
            throw e;
        }
    }

    // Never turn malformed key bytes into a different, editable Redis key.
    static final class TextCodec extends io.lettuce.core.codec.StringCodec {
        public String decodeKey(java.nio.ByteBuffer bytes) {
            try {
                return java.nio.charset.StandardCharsets.UTF_8
                        .newDecoder()
                        .decode(bytes)
                        .toString();
            } catch (java.nio.charset.CharacterCodingException e) {
                throw new IllegalArgumentException("Only UTF-8 data is supported", e);
            }
        }

        public String decodeValue(java.nio.ByteBuffer bytes) {
            return decodeKey(bytes);
        }
    }

    abstract static class Handler implements InvocationHandler {
        <T> T proxy(Class<T> api) {
            return api.cast(
                    Proxy.newProxyInstance(
                            getClass().getClassLoader(), new Class<?>[] {api}, this));
        }

        public Object invoke(Object self, Method m, Object[] args) throws Throwable {
            Object[] a = args == null ? new Object[0] : args;
            try {
                return switch (m.getName()) {
                    case "toString" -> getClass().getSimpleName();
                    case "equals" -> self == a[0];
                    case "hashCode" -> System.identityHashCode(self);
                    case "isWrapperFor" -> ((Class<?>) a[0]).isInstance(self);
                    case "unwrap" -> ((Class<?>) a[0]).cast(self);
                    case "getWarnings", "clearWarnings" -> null;
                    default -> call(self, m, a);
                };
            } catch (RuntimeException e) {
                throw new SQLException(e.getMessage(), "HY000", e);
            }
        }

        abstract Object call(Object self, Method m, Object[] a) throws SQLException;
    }

    static final class Session extends Handler {
        final RedisAccess redis;
        final String url, cat, user;
        final boolean auto;
        boolean readOnly, closed;

        Session(
                RedisAccess r,
                String url,
                String cat,
                String user,
                boolean auto,
                boolean readOnly) {
            this.readOnly = readOnly;
            this.auto = auto;
            redis = r;
            this.url = url;
            this.cat = cat;
            this.user = user;
        }

        Object call(Object self, Method m, Object[] a) throws SQLException {
            String op = m.getName();
            if (closed && !Set.of("close", "isClosed", "isValid").contains(op))
                throw new SQLException("Closed", "08003");
            return switch (op) {
                case "close", "abort" -> {
                    if (!closed) {
                        closed = true;
                        redis.close();
                    }
                    yield null;
                }
                case "isClosed" -> closed;
                case "isValid" -> !closed && redis.valid();
                case "getCatalog" -> cat;
                case "setCatalog" -> {
                    if (a[0] != null && !cat.equals(a[0]))
                        throw Sql.unsupported("cross-database access");
                    yield null;
                }
                case "getSchema", "setClientInfo", "setNetworkTimeout" -> null;
                case "getClientInfo" -> a.length == 0 ? new Properties() : null;
                case "getNetworkTimeout" -> 5000;
                case "getHoldability" -> ResultSet.CLOSE_CURSORS_AT_COMMIT;
                case "getTypeMap" -> new HashMap<>();
                case "getAutoCommit" -> true;
                case "setAutoCommit" -> {
                    if (!(boolean) a[0]) throw Sql.unsupported("transactions");
                    yield null;
                }
                case "getTransactionIsolation" -> Connection.TRANSACTION_NONE;
                case "isReadOnly" -> readOnly;
                case "setReadOnly" -> {
                    readOnly = (boolean) a[0];
                    yield null;
                }
                case "nativeSQL" -> a[0];
                case "createStatement" -> new Command(this, (Connection) self, null)
                        .proxy(Statement.class);
                case "prepareStatement" -> new Command(this, (Connection) self, (String) a[0])
                        .proxy(PreparedStatement.class);
                case "getMetaData" -> new Handler() {
                    Object call(Object md, Method method, Object[] args) throws SQLException {
                        String name = method.getName();
                        if (method.getReturnType() == ResultSet.class)
                            return Tables.metadata(cat, name, args);
                        return switch (name) {
                            case "getConnection" -> self;
                            case "getURL" -> url;
                            case "getUserName" -> user;
                            case "getDatabaseProductName" -> "Redis";
                            case "getDatabaseProductVersion" -> "unknown";
                            case "getDriverName" -> "Redis SQL JDBC";
                            case "getDriverVersion" -> "0.1.0";
                            case "getDriverMinorVersion" -> 1;
                            case "getJDBCMajorVersion" -> 4;
                            case "getJDBCMinorVersion" -> 2;
                            case "getIdentifierQuoteString" -> "\"";
                            case "getCatalogSeparator" -> ".";
                            case "getCatalogTerm" -> "database";
                            case "getSearchStringEscape" -> "\\";
                            case "isReadOnly" -> readOnly;
                            case "supportsGroupBy",
                                    "supportsExpressionsInOrderBy",
                                    "supportsOrderByUnrelated",
                                    "supportsBatchUpdates",
                                    "storesLowerCaseIdentifiers",
                                    "supportsMixedCaseQuotedIdentifiers",
                                    "supportsCatalogsInDataManipulation",
                                    "isCatalogAtStart",
                                    "supportsTableCorrelationNames",
                                    "supportsColumnAliasing",
                                    "allTablesAreSelectable" -> true;
                            case "supportsResultSetType" -> (int) args[0]
                                    == ResultSet.TYPE_FORWARD_ONLY;
                            case "supportsResultSetConcurrency" -> (int) args[1]
                                    == ResultSet.CONCUR_READ_ONLY;
                            case "getRowIdLifetime" -> RowIdLifetime.ROWID_UNSUPPORTED;
                            default -> {
                                Class<?> type = method.getReturnType();
                                if (type == boolean.class) yield false;
                                if (type == int.class) yield 0;
                                if (type == long.class) yield 0L;
                                if (type == String.class) yield "";
                                throw Sql.unsupported(name);
                            }
                        };
                    }
                }.proxy(DatabaseMetaData.class);
                default -> throw Sql.unsupported(op);
            };
        }
    }

    static final class Command extends Handler {
        final Session session;
        final Connection connection;
        final String prepared;
        private Ast.Statement parsed;
        final Map<Integer, Object> params = new HashMap<>();
        final List<Sql> batch = new ArrayList<>();
        int max, fetch, timeout, updated = -1;
        volatile boolean cancelled;
        long started;

        void check() throws SQLException {
            if (cancelled || Thread.currentThread().isInterrupted())
                throw new SQLException("Cancelled", "57014");
            if (timeout > 0 && System.nanoTime() - started >= timeout * 1000000000L)
                throw new SQLTimeoutException();
        }

        ResultSet result;
        boolean closed;

        Command(Session s, Connection c, String sql) {
            session = s;
            connection = c;
            prepared = sql;
        }

        void reset() throws SQLException {
            if (result != null) result.close();
            result = null;
            updated = -1;
        }

        void run(Sql q) throws SQLException {
            reset();
            cancelled = false;
            started = System.nanoTime();
            Engine engine = new Engine(session.redis, q, this);
            if (q.op.equals("read")) result = engine.read();
            else {
                if (session.readOnly) throw new SQLException("Read only", "25006");
                updated = engine.write();
            }
        }

        String text(Object[] a) throws SQLException {
            String text = prepared == null ? (String) a[0] : prepared;
            if (text == null || text.isBlank()) throw new SQLException("Empty statement", "42000");
            return text;
        }

        Sql parse(String text) throws SQLException {
            if (prepared == null) return new Sql(text, params, session.cat, max);
            if (parsed == null) parsed = SqlAstBuilder.parse(text);
            return new Sql(parsed, params, session.cat, max);
        }

        Object call(Object self, Method m, Object[] a) throws SQLException {
            String op = m.getName();
            if ((closed || session.closed) && !op.equals("close") && !op.equals("isClosed"))
                throw new SQLException("Statement closed");
            return switch (op) {
                case "close" -> {
                    reset();
                    closed = true;
                    yield null;
                }
                case "isClosed" -> closed || session.closed;
                case "getConnection" -> connection;
                case "setString",
                        "setObject",
                        "setLong",
                        "setInt",
                        "setShort",
                        "setBigDecimal",
                        "setNull",
                        "setNString" -> {
                    if (a[1] instanceof byte[]) throw Sql.unsupported("binary values");
                    params.put((Integer) a[0], op.equals("setNull") ? null : a[1]);
                    yield null;
                }
                case "clearParameters" -> {
                    params.clear();
                    yield null;
                }
                case "clearBatch" -> {
                    batch.clear();
                    yield null;
                }
                case "addBatch" -> {
                    String text = text(a);
                    if (session.auto && NativeCommand.detect(text))
                        throw Sql.unsupported("Redis command batch");
                    Sql q = parse(text);
                    if (q.op.equals("read")) throw Sql.unsupported("SELECT batch");
                    batch.add(q);
                    yield null;
                }
                case "executeBatch" -> {
                    int[] counts = new int[batch.size()];
                    int n = 0;
                    try {
                        for (Sql q : batch) {
                            run(q);
                            counts[n++] = updated;
                        }
                    } catch (SQLException | RuntimeException e) {
                        throw new BatchUpdateException(e.getMessage(), Arrays.copyOf(counts, n), e);
                    } finally {
                        batch.clear();
                    }
                    yield counts;
                }
                case "execute", "executeQuery", "executeUpdate", "executeLargeUpdate" -> {
                    reset();
                    String text = text(a);
                    if (session.auto && NativeCommand.detect(text)) {
                        if (!op.equals("execute") && !op.equals("executeQuery"))
                            throw new SQLException("Redis commands return a ResultSet", "07000");
                        var cmd = NativeCommand.parse(text, params);
                        if (session.readOnly && cmd.write())
                            throw new SQLException("Read only", "25006");
                        cancelled = false;
                        started = System.nanoTime();
                        check();
                        result = cmd.execute(session.redis, max);
                        if (op.equals("execute")) yield true;
                        yield result;
                    }
                    Sql q = parse(text);
                    if (!op.equals("execute") && op.equals("executeQuery") != q.op.equals("read"))
                        throw new SQLException("Wrong statement method");
                    run(q);
                    switch (op) {
                        case "executeQuery" -> {
                            yield result;
                        }
                        case "execute" -> {
                            yield result != null;
                        }
                        case "executeLargeUpdate" -> {
                            yield (long) updated;
                        }
                    }
                    yield updated;
                }
                case "getMoreResults" -> {
                    reset();
                    yield false;
                }
                case "getResultSet" -> result;
                case "getUpdateCount" -> updated;
                case "getLargeUpdateCount", "getLargeMaxRows" -> (long)
                        (op.equals("getLargeMaxRows") ? max : updated);
                case "setMaxRows", "setLargeMaxRows" -> {
                    max = ((Number) a[0]).intValue();
                    yield null;
                }
                case "getMaxRows" -> max;
                case "cancel" -> {
                    cancelled = true;
                    yield null;
                }
                case "setQueryTimeout" -> {
                    timeout = (int) a[0];
                    yield null;
                }
                case "getQueryTimeout" -> timeout;
                case "setFetchSize" -> {
                    fetch = (int) a[0];
                    yield null;
                }
                case "getFetchSize" -> fetch;
                case "getFetchDirection" -> ResultSet.FETCH_FORWARD;
                case "setFetchDirection", "setEscapeProcessing", "setPoolable" -> null;
                case "isPoolable", "isCloseOnCompletion" -> false;
                case "getMaxFieldSize" -> 0;
                case "getResultSetType" -> ResultSet.TYPE_FORWARD_ONLY;
                case "getResultSetConcurrency" -> ResultSet.CONCUR_READ_ONLY;
                case "getResultSetHoldability" -> ResultSet.CLOSE_CURSORS_AT_COMMIT;
                default -> throw Sql.unsupported(op);
            };
        }
    }
}
