# Redis SQL JDBC

[简体中文](README.zh.md) · **English**

Run SQL and native Redis commands on the same JDBC connection. The driver exposes **6 virtual tables** and supports **68 Redis commands**. For example, write a string with `SET` and query its value and remaining lifetime with `SELECT`. No schema setup or data synchronization is required.

Version **0.1.0** · Java 17+ · Lettuce 6.5.5.RELEASE · ANTLR 4.13.2 · UTF-8 text only

[Quick start](#quick-start) · [Driver configuration](#driver-configuration) · [SQL syntax](#sql-syntax) · [Redis commands](#redis-commands) · [Execution plans](#execution-plans) · [Limitations](#limitations)

## Quick start

Maven coordinates `io.github.jilstingray:redis-jdbc:0.1.0`

Build from the repository root with JDK 17+ and Maven. Redis 6+ is recommended because SQL updates to strings use `KEEPTTL`.

```sh
mvn package
```

Use **`target/redis-jdbc-0.1.0.jar`**, which bundles the dependencies. The smaller `original-redis-jdbc-0.1.0.jar` omits them. Maven generates the parser from [RedisSql.g4](src/main/antlr4/io/github/jilstingray/redis/jdbc/parser/RedisSql.g4) and relocates the ANTLR runtime when packaging the driver.

### Java example

Save the following as `HelloRedis.java`. It connects to local Redis by default, writes a random key that expires in 60 seconds, and reads it back through SQL. Set `REDIS_JDBC_URL`, `REDIS_USER`, and `REDIS_PASSWORD` to override the connection settings.

```java
import java.sql.DriverManager;
import java.util.Properties;
import java.util.UUID;

public class HelloRedis {
    public static void main(String[] args) throws Exception {
        String url = System.getenv().getOrDefault(
                "REDIS_JDBC_URL", "jdbc:redissql://127.0.0.1:6379/0");
        Properties props = new Properties();
        props.setProperty("user", System.getenv().getOrDefault("REDIS_USER", ""));
        props.setProperty("password", System.getenv().getOrDefault("REDIS_PASSWORD", ""));

        String key = "jdbc:demo:" + UUID.randomUUID();
        try (var db = DriverManager.getConnection(url, props);
             var put = db.prepareStatement("SET ? ? EX 60");
             var get = db.prepareStatement(
                     "SELECT value, ttl FROM redis_strings WHERE key_name = ?")) {
            put.setString(1, key);
            put.setString(2, "Hello Redis");
            try (var reply = put.executeQuery()) {
                if (reply.next()) System.out.println(reply.getString("value"));
            }
            get.setString(1, key);
            try (var rows = get.executeQuery()) {
                if (rows.next()) {
                    System.out.println(rows.getString("value") + " / TTL " + rows.getLong("ttl"));
                }
            }
        }
    }
}
```

```sh
java -cp target/redis-jdbc-0.1.0.jar HelloRedis.java
```

Expect `OK`, followed by `Hello Redis / TTL 60`. The remaining lifetime may be slightly shorter. JDBC discovers the driver automatically.

### DBeaver and CloudBeaver

1. Load the bundled JAR in the generic JDBC driver configuration. For CloudBeaver, make the JAR available on the server.
2. Set the driver class to `io.github.jilstingray.redis.jdbc.RedisDriver`. Use `jdbc:redissql://{host}:{port}/{database}` as the direct connection template. For multiple hosts, enter the full URL.
3. Set credentials in the driver properties and leave auto-commit enabled. Expand the catalog, such as `db0`, to see the virtual tables. Try `PING` or, in SQL-only mode, `SELECT * FROM redis_keys LIMIT 5;`.

Some clients split or validate statements before calling JDBC. If the editor rejects native commands, try the Java example to test the driver independently.

## Driver configuration

| Mode | Example JDBC URL | Node selection |
|---|---|---|
| Direct | `jdbc:redissql://127.0.0.1:6379/0` | Always use the specified data node |
| MasterReplica | `jdbc:redissql:masterreplica://r1:6379,r2:6379/2?readFrom=replicaPreferred` | One address enables discovery. Multiple addresses restrict the connection to the listed nodes |
| Sentinel | `jdbc:redissql:sentinel://s1:26379,s2:26379,s3:26379/2?master=mymaster` | Discover the primary through Sentinel and follow failovers |
| Cluster | `jdbc:redissql:cluster://r1:7000,r2:7000,r3:7000/0` | Route by hash slot and refresh the topology. DB 0 only |

The default data port is 6379, the Sentinel port is 26379, and the database is 0. Each connection uses one database. Redis `SELECT` cannot switch databases. MasterReplica does not elect a primary. Reconnect after role changes. The JDBC host must be able to reach the addresses advertised by Sentinel and Cluster.

### Connection properties

Use JDBC `Properties` or the client's driver properties. Direct URLs accept no query parameters. The other modes accept `readFrom`, and Sentinel also accepts `master`. URL values take precedence over properties with the same name. **Keep credentials out of the URL.**

| Property | Default | Purpose |
|---|---|---|
| `user`, `password` | Empty | Data node credentials |
| `sentinelUser`, `sentinelPassword` | Empty | Separate Sentinel credentials. The driver does not reuse the data node password |
| `master` | None | Required for Sentinel. Use the monitored service name |
| `ssl` | `false` | Enable TLS for every node on the connection, including Sentinels |
| `readFrom` | `master` | Read policy for MasterReplica, Sentinel, and Cluster |
| `readOnly` | `false` | Initial read-only flag. Blocks SQL and native writes. Change it with `Connection.setReadOnly` |
| `syntax` | `auto` | `auto` detects SQL and Redis commands. `sql` accepts SQL only |

Choose `master` (primary only), `masterPreferred` (prefer the primary), `replica` (replicas only), or `replicaPreferred` (prefer replicas). The read policy does not block writes. Replicas can lag, so use `master` when you need to read a value immediately after writing it. Enforce write restrictions with Redis ACLs as well.

### JDBC methods

Execute one statement per call. A trailing semicolon is optional. In `auto` mode, the driver checks the first word against the supported Redis commands and sends other input to the SQL parser. A SQL parse error never triggers a retry as a native command.

| Input | JDBC method | Result |
|---|---|---|
| SQL queries and execution plans | `executeQuery` or `execute` | `ResultSet` |
| SQL writes | `executeUpdate` or `execute` | Update count. Sequential batches supported |
| Redis commands, including writes such as `SET` | `executeQuery` or `execute` | `ResultSet`, update count -1. No batching |

After `execute`, call `getResultSet()` if it returns true or `getUpdateCount()` otherwise. Both syntaxes support positional `?` parameters in a `PreparedStatement`.

## SQL syntax

### Virtual tables

| Table | Primary key | Other columns | SQL writes |
|---|---|---|---|
| `redis_keys` | `key_name` | `key_type`, `ttl`, `size` | Update TTL or delete the entire key |
| `redis_strings` | `key_name` | `value`, `ttl` | Insert, update the value, or delete |
| `redis_hashes` | `key_name`, `field_name` | `value` | Insert, update, or delete a field |
| `redis_lists` | `key_name`, `item_index` | `value` | Read-only, zero-based index |
| `redis_sets` | `key_name`, `member` | — | Read-only |
| `redis_zsets` | `key_name`, `member` | `score` | Read-only |

`size` counts bytes for strings and elements for common collections. Set `ttl` to a positive number of seconds to expire a key or to `-1` to remove expiration. Use native Redis commands to write to lists, sets, and sorted sets.

### Queries

```sql
SELECT key_name, key_type, ttl, size
FROM redis_keys
WHERE key_name LIKE 'demo:%' AND key_type IN ('string', 'hash')
ORDER BY size DESC, key_name LIMIT 20 OFFSET 0;

SELECT key_type, COUNT(*) AS n, SUM(size) AS total_size
FROM redis_keys
WHERE key_name LIKE 'demo:%' AND size IS NOT NULL
GROUP BY key_type HAVING COUNT(*) >= 2
ORDER BY n DESC;

SELECT member, score FROM redis_zsets
WHERE key_name = 'demo:rank' ORDER BY score DESC LIMIT 10;
```

| Feature | Supported syntax |
|---|---|
| Queries | Single-table `SELECT`, projections, table and column aliases, `DISTINCT`, current catalog qualification such as `db0.redis_keys` |
| Filters | Comparisons, `AND`, `OR`, `[NOT] IN`, `[NOT] BETWEEN`, `[NOT] LIKE`, `IS [NOT] NULL` |
| Expressions | Arithmetic, `CASE WHEN`, `COALESCE`, `UPPER`, `LOWER`, `TRIM`, `LENGTH`, `CONCAT` |
| Redis functions | `TTL(key_name)` requires a `ttl` column. `TYPE(key_name)` requires a `key_type` column |
| Aggregation | `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`, `GROUP BY`, `HAVING` |
| Sorting and pagination | Multi-column `ORDER BY`, aliases, `ASC`, `DESC`, `LIMIT n OFFSET m` or `LIMIT m,n` |

### Writes

Run these statements individually in a test database where the example keys do not exist. SQL `INSERT` rejects duplicate primary keys. SQL `UPDATE` preserves a string's TTL. Native `SET` overwrites an existing key and clears its TTL by default.

```sql
INSERT INTO redis_strings (key_name, value) VALUES ('demo:msg', 'first');
UPDATE redis_keys SET ttl = 600 WHERE key_name = 'demo:msg';
UPDATE redis_strings SET value = 'second' WHERE key_name = 'demo:msg';
SELECT value, ttl FROM redis_strings WHERE key_name = 'demo:msg';

INSERT INTO redis_hashes (key_name, field_name, value) VALUES ('demo:user', 'name', 'Alice');
UPDATE redis_hashes SET value = 'Bob' WHERE key_name = 'demo:user' AND field_name = 'name';
DELETE FROM redis_hashes WHERE key_name = 'demo:user' AND field_name = 'name';
DELETE FROM redis_keys WHERE key_name = 'demo:msg';
```

Each `INSERT` writes one row. Each `UPDATE` changes one column. Both `UPDATE` and `DELETE` require equality conditions on the full primary key, joined with `AND` for composite keys. Deleting the last hash field removes the key. Each SQL write runs atomically through a fixed Lua script and requires permission for `EVAL` and the commands the script invokes.

## Redis commands

Command names are case-insensitive. Arguments retain their case. The parser supports single and double quotes, empty strings, and escapes inside quotes. An unquoted, standalone `?` binds a parameter. Use `"?"` for a literal question mark. Native parameters cannot be NULL or binary.

```text
SET demo:msg "hello world" EX 60
GET demo:msg
ZADD demo:rank 12.5 alice 18 bob
ZRANGE demo:rank 0 -1 WITHSCORES
SCAN 0 MATCH demo:* COUNT 100
```

| Type | Reads | Writes |
|---|---|---|
| General | `PING ECHO DBSIZE TYPE EXISTS TTL PTTL SCAN` | `DEL UNLINK EXPIRE PEXPIRE PERSIST RENAME RENAMENX` |
| String | `GET MGET STRLEN GETRANGE` | `SET SETEX PSETEX SETNX MSET MSETNX APPEND INCR DECR INCRBY DECRBY` |
| Hash | `HGET HMGET HGETALL HLEN HEXISTS HKEYS HVALS HSTRLEN HSCAN` | `HSET HSETNX HDEL HINCRBY` |
| List | `LLEN LINDEX LRANGE` | `LPUSH RPUSH LSET LTRIM LREM LPOP RPOP` |
| Set | `SCARD SMEMBERS SISMEMBER SSCAN` | `SADD SREM` |
| Sorted Set | `ZCARD ZSCORE ZRANGE ZREVRANGE ZCOUNT ZSCAN` | `ZADD ZREM` |
| Stream | `XLEN` | — |

- **Options.** `PING` takes no arguments. `LPOP` and `RPOP` pop one element per call. The driver excludes `SET ... GET` and `ZADD ... INCR`. `ZRANGE` and `ZREVRANGE` support rank ranges with optional `WITHSCORES`.
- **Result columns.** Scalars use `value`. Missing values become SQL NULL. `MGET` returns `key_name, value`. `HMGET` and `HGETALL` return `field_name, value`. Sorted set ranges return `member` and optionally `score`.
- **Cursors.** Scans accept `MATCH` and `COUNT` (1–10,000). Start at 0 and pass back each `next_cursor` until it returns 0. An empty page can still have a continuation. Cluster `SCAN` tokens are single-use strings tied to the same JDBC connection. Pass them back unchanged.
- **Cross-slot commands.** Cluster supports cross-slot `MGET`, `EXISTS`, `DEL`, and `UNLINK`. Deletes can partially succeed. `MSET`, `MSETNX`, `RENAME`, and `RENAMENX` require all keys to share a slot. Use a common hash tag as in `order:{42}:state` and `order:{42}:total`.

## Execution plans

```sql
EXPLAIN SELECT member, score FROM redis_zsets
WHERE key_name = 'demo:rank' ORDER BY score DESC LIMIT 10;

EXPLAIN ANALYZE SELECT value, ttl FROM redis_strings
WHERE key_name IN ('order:{42}:state', 'order:{43}:state');
```

Both forms accept only `SELECT`. `EXPLAIN` produces a static plan. `EXPLAIN ANALYZE` runs the query once and returns statistics in place of the business data. Use `row_type` to interpret the rows.

| Row type | Contents |
|---|---|
| `PLAN` | Access strategy and primary commands. After execution, includes keys visited, rows examined, rows matched, final row count, and elapsed time |
| `ROUTE` | Slot ranges, primary, known replicas, and key counts per shard for multi-shard queries. Single-shard details appear on the PLAN row |
| `COMMAND` | Logical call counts and cumulative synchronous time by Lettuce command. Pipelined TTL reports counts only |

Routing uses a topology snapshot taken before execution. `node` identifies the slot owner. A replica may serve the actual read. Logical calls exclude internal splits and retries.

## Limitations

- The driver implements a JDBC subset with auto-commit. It does not support rollback, cross-database queries, joins, subqueries, window functions, or DDL. Earlier writes in a failed batch may have taken effect.
- Results are built in memory. The driver caps buffered rows, distinct values, and groups at 10,000 each. The text budget is about 32 MiB. SQL scans allow 100,000 iterations and entries combined. Individual Redis requests have a five-second timeout.
- Narrow queries with `key_name = ?` or `IN` where possible. Local sorting can hit the limit before pagination. Scans provide no consistent snapshot. Native commands may receive the full response before checking its size. Prefer cursors or bounded ranges for large collections.
- Local tests on Redis 7.4.2 covered all four modes, separate Sentinel authentication, and controlled Sentinel and Cluster failovers. TLS, production permission policies, large workloads, and client interfaces have not been fully validated.

## Tests and references

`mvn test` skips integration tests whose connection settings are absent. The following command creates and deletes random keys in a dedicated test database on the specified local port.

```sh
mvn -Dredis.port=32768 test
```

[Multi-node configuration and tests](docs/connections.md) · [Syntax, result columns, and execution metrics](docs/dual-syntax.md) · [Test sources](src/test/java/io/github/jilstingray/redis/jdbc)
