# SQL and Redis commands

[简体中文](dual-syntax.zh.md) · **English**

[Project home](../README.md) · [Connection settings](connections.md)

SQL and native Redis commands share one logical Lettuce connection. The default JDBC setting is `syntax=auto`. For a direct connection, use `jdbc:redissql://127.0.0.1:6379/0`. See [connection settings](connections.md) for other deployment modes.

The default mode allows native Redis writes. Set `syntax=sql` in JDBC properties to disable native commands. To restrict writes, also configure Redis ACLs.

## JDBC usage

```java
try (var c = DriverManager.getConnection("jdbc:redissql://127.0.0.1:6379/0");
     var set = c.prepareStatement("SET ? ? EX 60");
     var read = c.prepareStatement("SELECT value FROM redis_strings WHERE key_name=?")) {
    set.setString(1, "demo:msg");
    set.setString(2, "hello world");
    try (var result = set.executeQuery()) {
        if (result.next()) System.out.println(result.getString("value")); // OK
    }
    read.setString(1, "demo:msg");
    try (var result = read.executeQuery()) {
        if (result.next()) System.out.println(result.getString("value")); // hello world
    }
}
```

- Execute one statement per call. A trailing semicolon and leading SQL line or block comments are allowed. The driver matches the first word against the supported Redis commands, ignoring case. It sends other input to the SQL parser. SQL errors never trigger a retry as a native command. The URL selects the logical database, and Redis `SELECT` cannot change it.
- Native commands accept single and double quotes, empty strings, and escapes inside quotes for backslashes, quotes, newlines, carriage returns, and tabs. A standalone, unquoted `?` binds one positional parameter. Use `"?"` for a literal question mark. Native parameters cannot be NULL or binary.
- Use `execute` or `executeQuery` for all native commands, including writes. They return a `ResultSet` with an update count of -1. The driver rejects `executeUpdate`, `executeLargeUpdate`, and batching for native commands. Read-only connections reject writes before sending them. SQL writes support `executeUpdate` and return an update count.
- Native writes follow Redis semantics. By default, `SET` overwrites an existing key and clears its TTL. SQL `INSERT` rejects duplicate primary keys, and SQL `UPDATE` preserves a string's TTL.

## Supported Redis commands

The driver recognizes 68 commands.

| Category | Reads | Writes |
|---|---|---|
| General | PING, ECHO, DBSIZE, TYPE, EXISTS, TTL, PTTL, SCAN | DEL, UNLINK, EXPIRE, PEXPIRE, PERSIST, RENAME, RENAMENX |
| String | GET, MGET, STRLEN, GETRANGE | SET, SETEX, PSETEX, SETNX, MSET, MSETNX, APPEND, INCR, DECR, INCRBY, DECRBY |
| Hash | HGET, HMGET, HGETALL, HLEN, HEXISTS, HKEYS, HVALS, HSTRLEN, HSCAN | HSET, HSETNX, HDEL, HINCRBY |
| List | LLEN, LINDEX, LRANGE | LPUSH, RPUSH, LSET, LTRIM, LREM, LPOP, RPOP |
| Set | SCARD, SMEMBERS, SISMEMBER, SSCAN | SADD, SREM |
| Sorted Set | ZCARD, ZSCORE, ZRANGE, ZREVRANGE, ZCOUNT, ZSCAN | ZADD, ZREM |
| Stream | XLEN | — |

`PING` takes no arguments. `LPOP` and `RPOP` return one element per call. The driver does not support the `GET` option on `SET` or the `INCR` option on `ZADD`. Use rank-based start and stop positions for `ZRANGE` and `ZREVRANGE`, optionally followed by `WITHSCORES`.

Scans accept `MATCH` and `COUNT` with a count from 1 to 10,000. The driver or Redis validates other arguments. Command availability depends on your server version and permissions.

## Result sets

| Command or reply | Columns |
|---|---|
| Status, integer, string, or `ZSCORE` | One `value` column of type `VARCHAR`, `BIGINT`, `VARCHAR`, or `DOUBLE`, respectively. Missing values become SQL NULL |
| `MGET` | `key_name`, `value`. Preserves input order and duplicate keys |
| `HMGET`, `HGETALL` | `field_name`, `value` |
| `HKEYS`, `HVALS`, `LRANGE`, `SMEMBERS` | One row per item in `value` |
| `ZRANGE`, `ZREVRANGE` | `member`, plus `score` when using `WITHSCORES` |
| `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` | `next_cursor` followed by the corresponding data columns: `key_name`, `field_name` and `value`, `member`, or `member` and `score` |

Start a scan at `0` and pass the returned `next_cursor` into the next call until it returns the string `0`. An empty page contains one row with the cursor and NULL data columns. If a page exceeds JDBC `maxRows`, the driver reports an error to avoid losing entries through truncation.

In Cluster mode, each `SCAN` continuation token is a single-use string tied to the current JDBC connection. Pass it back unchanged. The driver rejects cross-slot `MSET`, `MSETNX`, `RENAME`, and `RENAMENX` before execution. See [Cluster behavior](connections.md#cluster).

For large collections, prefer cursors or bounded ranges. Native result sets are limited to 10,000 rows and about 32 MiB of text. The full Redis reply may occupy more memory before the driver applies these limits.

## SQL query examples

```sql
SELECT key_name AS k, key_type, size FROM redis_keys
WHERE (key_type IN ('string','hash') OR key_type='list')
  AND key_name LIKE 'demo:%' AND size BETWEEN 1 AND 1024
ORDER BY size DESC, key_name ASC LIMIT 50 OFFSET 0;

SELECT item_index, value FROM redis_lists
WHERE key_name='demo:queue' AND item_index >= 0 ORDER BY item_index LIMIT 20;

SELECT member FROM redis_sets WHERE key_name='demo:tags' AND member NOT LIKE 'old%';

SELECT COUNT(*) AS n, MIN(score) AS low, MAX(score) AS high,
       SUM(score) AS total, AVG(score) AS mean_score
FROM redis_zsets WHERE key_name IN ('demo:rank','demo:rank2');
```

## SQL expressions and grouping

```sql
SELECT key_type, COUNT(*) AS n, SUM(size) AS total_size
FROM redis_keys
WHERE key_name LIKE 'demo:%' AND size IS NOT NULL
GROUP BY key_type
HAVING COUNT(*) >= 2
ORDER BY n DESC;

SELECT DISTINCT UPPER(TRIM(value)) AS normalized
FROM redis_strings WHERE key_name IN ('demo:a', 'demo:b');

SELECT key_name, TYPE(key_name) AS kind, TTL(key_name) AS seconds_left,
       CASE WHEN ttl < 0 THEN 'permanent' ELSE 'expiring' END AS state,
       size * 2 AS doubled
FROM redis_keys WHERE key_name LIKE 'demo:%' LIMIT 100;
```

- Single-table queries support column aliases, `DISTINCT`, `AND`, `OR`, comparisons, `[NOT] IN`, `[NOT] LIKE`, `[NOT] BETWEEN`, `IS [NOT] NULL`, arithmetic, searched `CASE WHEN` expressions, `COALESCE`, `UPPER`, `LOWER`, `TRIM`, `LENGTH`, and `CONCAT`. `LENGTH` counts Unicode code points. Text comparisons use Java string ordering.
- `GROUP BY` accepts source columns. In grouped queries, aggregate any selected column outside the grouping keys. `SUM` and `AVG` require numeric inputs. `HAVING` and `ORDER BY` can reference projection aliases. Without `GROUP BY`, aggregation covers all matching rows. Both `LIMIT n OFFSET m` and `LIMIT m,n` are supported. Joins, subqueries, window functions, and DDL are unsupported.
- `TTL(key_name)` reads the current virtual table's `ttl` column. `TYPE(key_name)` reads its `key_type` column. Each function requires the corresponding column. Use `redis_keys` when you need both.
- SQL writes require the full primary key. For `UPDATE` and `DELETE`, use equality predicates on the key columns, joined with `AND` for composite keys. The `redis_lists`, `redis_sets`, and `redis_zsets` tables are read-only in SQL. Use native commands to modify the underlying collections.

## Execution plans

```sql
EXPLAIN SELECT member, score FROM redis_zsets
WHERE key_name='demo:rank' ORDER BY score DESC LIMIT 10;
```

`EXPLAIN` builds a plan without executing the target query. `EXPLAIN ANALYZE` runs the query once, discards the data rows, and returns execution statistics. Both accept a single `SELECT` with optional `PreparedStatement` parameters. Neither accepts writes or native commands.

Analysis uses the same read-only checks, timeouts, cancellation checks, and resource limits as the underlying query. For a large database, inspect the static plan before running the query.

```sql
EXPLAIN ANALYZE SELECT value, ttl FROM redis_strings
WHERE key_name IN ('order:{42}:state','order:{43}:state');

EXPLAIN ANALYZE SELECT COUNT(*) FROM redis_hashes WHERE key_name='demo:h';
```

### Reading the results

The first row is always `PLAN`. The first four columns retain their original order. `operation` describes the access strategy, `redis_command` names the main planned command, `key_name` shows a single-key condition, and `processing` lists processing steps. Iterate through the entire JDBC result set and use `row_type` to interpret subsequent rows.

Static plans report NULL for runtime metrics. An analyzed query that makes no Redis calls reports zero calls.

| `row_type` | Meaning |
|---|---|
| `PLAN` | Plan and totals for the full query. For a single shard, this row also contains the routing details |
| `ROUTE` | One row per planned primary shard when multiple shards are involved. Compare `planned_keys` with `keys_visited` |
| `COMMAND` | Only returned by `EXPLAIN ANALYZE`. Groups actual Lettuce calls by command, including auxiliary calls such as `TYPE` and `SCAN` |

| Metric | How to interpret it |
|---|---|
| `planned_keys` | Number of distinct keys planned for direct lookup. NULL for scans |
| `keys_visited` | Keys passed to direct lookups or submitted to `MGET`, including missing keys. Prefetching can visit more keys than the output contains. This count excludes Redis's internal scan work |
| `rows_examined` | Virtual table rows evaluated by the local `WHERE` predicate |
| `rows_matched` | Rows matching `WHERE` before aggregation, deduplication, and local pagination. When Redis computes `COUNT(*)` directly, `rows_examined` can be zero while `rows_matched` is positive. When Redis applies rank pagination, only the retrieved page counts |
| `actual_rows` | Output rows after aggregation, `HAVING`, deduplication, and pagination. A simple `COUNT(*)` normally returns one row even when the count is zero |
| `redis_calls` | Logical driver calls. A cross-slot `MGET` counts once. Lettuce's internal splits, retries, and redirects do not add to the count |
| `time_ms` | On `PLAN`, elapsed time to execute the query and build its data result set, excluding parsing, planning, and report generation. On `COMMAND`, cumulative time for synchronous calls of that type. Pipelined `TTL` reports submission counts and NULL time. Do not add times across rows |

### Cluster routing

The `mode` column identifies the connection as `DIRECT`, `MASTER_REPLICA`, `SENTINEL`, or `CLUSTER`. Direct connections use `DIRECT` routing. MasterReplica and Sentinel use `ROLE_BASED` routing and leave the node address empty.

For Cluster, the driver uses its cached topology and UTF-8 key bytes to calculate Redis hash slots, including shared hash tags.

| `routing` | Scope |
|---|---|
| `SINGLE_SLOT` | One hash slot |
| `MULTI_SLOT` | Multiple slots on one primary shard |
| `MULTI_SHARD` | Direct lookups across primary shards |
| `ALL_SHARDS` | A scan across all shards |

- `slot` contains a slot number or compact ranges such as `3300,7365-7367`. For a scan, it shows the full planned range for the shard. A query that reaches its `LIMIT` early may skip some shards.
- `node` identifies the primary that owns the slot. `replica_nodes` lists its known replicas, and `read_from` shows the connection's read policy. For multiple shards, addresses appear on `ROUTE` rows. Missing topology information can leave addresses NULL.
- The report uses a snapshot taken before execution. Replica selection, redirects, or failover may change which node serves a request. The driver groups `keys_visited` by slot ownership in the snapshot and does not trace individual network hops. Check key names and node addresses before sharing reports.

### Optimizer choices

| Query condition | Main access strategy |
|---|---|
| String keys selected by `key_name IN` with literals or bound values | Batched `MGET`. If the query needs `ttl`, pipeline asynchronous `TTL` calls for matching keys |
| Hash fields selected by `field_name` equality or an `IN` list | `HGET` or batched `HMGET` |
| Simple `COUNT(*)` for a single collection key without additional filters, grouping, or sorting | `HLEN`, `LLEN`, `SCARD`, or `ZCARD` |
| One sorted set ordered only by `score`, limited to at most 10,000 rows without additional filters or deduplication | `ZRANGE` or `ZREVRANGE` with Redis applying the offset and limit |
| Sorted set scores filtered by `BETWEEN` with literals or bound values | Paginated `ZRANGEBYSCORE` |
| Other queries | Type-specific scans or direct lookups followed by local evaluation of the remaining conditions |

The optimizer never narrows a scan using just one branch of an `OR` expression. Local sorting, deduplication, and grouping use memory. The driver buffers up to 10,000 rows, distinct values, or groups, with a text budget of about 32 MiB. Scans do not provide a consistent snapshot.

## Maintaining the SQL dialect

[RedisSql.g4](../src/main/antlr4/io/github/jilstingray/redis/jdbc/parser/RedisSql.g4) defines the grammar. Maven generates the lexer, parser, and visitor under `target` during `generate-sources`. `SqlAstBuilder` converts the parse tree into independent `Ast` records. A `PreparedStatement` reuses the syntax tree and binds parameters on each execution.

`Sql` and `Expressions` validate semantics. `QueryPlanner` selects the access strategy. `Engine` reads data through Lettuce, and `QueryResults` handles grouping, projection, and pagination. Native commands go through `NativeCommand`.

DBeaver and CloudBeaver may split statements or validate SQL before calling JDBC. The project's tests cover the JDBC layer. The host editors and approval workflows have not been verified.
