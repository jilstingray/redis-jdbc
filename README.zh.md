# Redis SQL JDBC

**简体中文** · [English](README.md)

在同一个 JDBC 连接中执行 SQL 和 Redis 原生命令。驱动将 Redis 数据映射为 **6 张虚拟表**，支持 **68 条 Redis 命令**。例如，用 `SET` 写入字符串后，可以用 `SELECT` 查询它的值和剩余有效期，无需建表或同步数据。

版本 **0.1.0** · Java 17+ · Lettuce 6.5.5.RELEASE · ANTLR 4.13.2 · 仅支持 UTF-8 文本

[快速开始](#快速开始) · [驱动配置](#驱动配置) · [SQL 语法](#sql-语法) · [Redis 命令](#redis-命令) · [执行计划](#执行计划) · [使用限制](#使用限制)

## 快速开始

Maven 坐标 `io.github.jilstingray:redis-jdbc:0.1.0`

在项目根目录使用 JDK 17+ 和 Maven 构建。建议使用 Redis 6+，SQL 更新字符串时需要 `KEEPTTL`。

```sh
mvn package
```

使用包含依赖的 **`target/redis-jdbc-0.1.0.jar`**。`original-redis-jdbc-0.1.0.jar` 不含依赖。Maven 会从 [RedisSql.g4](src/main/antlr4/io/github/jilstingray/redis/jdbc/parser/RedisSql.g4) 生成解析器，并在打包时重定位 ANTLR 运行时。

### Java 示例

将下列代码保存为 `HelloRedis.java`。示例默认连接本机 Redis，创建一个 60 秒后自动过期的随机键，用 Redis 命令写入，再通过 SQL 读取。设置环境变量 `REDIS_JDBC_URL`、`REDIS_USER` 和 `REDIS_PASSWORD` 可覆盖连接配置。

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

正常情况下先输出 `OK`，再输出 `Hello Redis / TTL 60`，剩余秒数可能略小。JDBC 会自动发现驱动。

### DBeaver 和 CloudBeaver

1. 在通用 JDBC 驱动配置中加载完整 JAR。CloudBeaver 需要在服务端提供该 JAR。
2. 驱动类填写 `io.github.jilstingray.redis.jdbc.RedisDriver`。单机 URL 模板为 `jdbc:redissql://{host}:{port}/{database}`。多节点连接请使用完整 URL。
3. 在驱动属性中设置凭据，保持自动提交。连接后展开 `db0` 等目录查看虚拟表。可先执行 `PING`，或在仅 SQL 模式下执行 `SELECT * FROM redis_keys LIMIT 5;`。

客户端可能在调用 JDBC 前拆分或校验语句。若编辑器拒绝原生命令，可用上面的 Java 示例单独验证驱动。

## 驱动配置

| 模式 | JDBC URL 示例 | 节点选择 |
|---|---|---|
| 直连 | `jdbc:redissql://127.0.0.1:6379/0` | 始终连接指定数据节点 |
| MasterReplica | `jdbc:redissql:masterreplica://r1:6379,r2:6379/2?readFrom=replicaPreferred` | 单地址自动发现主从，多地址只使用列出的节点 |
| Sentinel | `jdbc:redissql:sentinel://s1:26379,s2:26379,s3:26379/2?master=mymaster` | 通过哨兵发现主节点并跟随切主 |
| Cluster | `jdbc:redissql:cluster://r1:7000,r2:7000,r3:7000/0` | 按槽位路由并刷新拓扑，仅支持 DB 0 |

数据端口默认为 6379，哨兵端口默认为 26379，逻辑库默认为 0。每个连接绑定一个库，不能用 Redis `SELECT` 切库。MasterReplica 不负责选主，角色变化后应重连。Sentinel 和 Cluster 公布的节点地址必须能从驱动所在主机访问。

### 连接属性

通过 JDBC `Properties` 或客户端驱动属性配置。直连 URL 不接受查询参数。其余模式允许 `readFrom`，Sentinel 还允许 `master`。URL 中的值优先于同名属性。**请勿在 URL 中填写凭据。**

| 属性 | 默认值 | 用途 |
|---|---|---|
| `user`、`password` | 空 | 数据节点账号和密码 |
| `sentinelUser`、`sentinelPassword` | 空 | 独立的哨兵凭据，不自动沿用数据节点密码 |
| `master` | 无 | Sentinel 必填，填写哨兵监控的服务名 |
| `ssl` | `false` | 为连接涉及的所有节点启用 TLS，包括哨兵 |
| `readFrom` | `master` | 主从、哨兵和集群模式的读取策略 |
| `readOnly` | `false` | 初始只读状态，拦截 SQL 和原生写入，可用 `Connection.setReadOnly` 修改 |
| `syntax` | `auto` | `auto` 自动识别两种语法，`sql` 仅允许 SQL |

`readFrom` 可选 `master`（只读主节点）、`masterPreferred`（主节点优先）、`replica`（只读副本）或 `replicaPreferred`（副本优先）。读策略不禁止写入。副本可能有复制延迟，写后立即读取建议用 `master`。需要限制写入时，请同时配置 Redis ACL。

### JDBC 调用方式

每次执行一条语句，可带末尾分号。`auto` 按首词匹配 Redis 命令，其他输入交给 SQL 解析器。SQL 解析失败不会回退执行 Redis 命令。

| 输入 | JDBC 方法 | 返回值 |
|---|---|---|
| SQL 查询、执行计划 | `executeQuery` 或 `execute` | `ResultSet` |
| SQL 写入 | `executeUpdate` 或 `execute` | 更新计数，支持顺序批处理 |
| Redis 命令，包括 `SET` 等写操作 | `executeQuery` 或 `execute` | `ResultSet`，更新计数为 -1，不支持批处理 |

使用 `execute` 时，根据返回的布尔值调用 `getResultSet()` 或 `getUpdateCount()`。两种语法都支持 `PreparedStatement` 的位置参数 `?`。

## SQL 语法

### 虚拟表

| 表 | 主键 | 其他列 | SQL 写入 |
|---|---|---|---|
| `redis_keys` | `key_name` | `key_type`, `ttl`, `size` | 修改 TTL、删除整个键 |
| `redis_strings` | `key_name` | `value`, `ttl` | 新增、修改值、删除 |
| `redis_hashes` | `key_name`, `field_name` | `value` | 新增、修改、删除字段 |
| `redis_lists` | `key_name`, `item_index` | `value` | 只读，索引从 0 开始 |
| `redis_sets` | `key_name`, `member` | — | 只读 |
| `redis_zsets` | `key_name`, `member` | `score` | 只读 |

`size` 对字符串表示字节数，对常见集合表示元素数。`ttl` 以秒计，写入正整数设置过期时间，写入 `-1` 取消过期。后三张表可通过原生 Redis 命令写入。

### 查询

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

| 功能 | 支持范围 |
|---|---|
| 查询 | 单表 `SELECT`、投影、表和列别名、`DISTINCT`、当前库限定名（如 `db0.redis_keys`） |
| 条件 | 比较运算、`AND`、`OR`、`[NOT] IN`、`[NOT] BETWEEN`、`[NOT] LIKE`、`IS [NOT] NULL` |
| 表达式 | 算术、`CASE WHEN`、`COALESCE`、`UPPER`、`LOWER`、`TRIM`、`LENGTH`、`CONCAT` |
| Redis 函数 | `TTL(key_name)` 和 `TYPE(key_name)` 要求当前表分别具有 `ttl` 和 `key_type` 列 |
| 聚合 | `COUNT`、`MIN`、`MAX`、`SUM`、`AVG`、`GROUP BY`、`HAVING` |
| 排序与分页 | 多列 `ORDER BY`、别名、`ASC`、`DESC`、`LIMIT n OFFSET m` 或 `LIMIT m,n` |

### 写入

请在测试库逐条执行，确保示例键尚不存在。SQL `INSERT` 拒绝重复主键，字符串 `UPDATE` 保留原 TTL。原生 `SET` 默认覆盖已有键并清除原 TTL。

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

单次 `INSERT` 写一行，`UPDATE` 只改一列。`UPDATE` 和 `DELETE` 必须用等值条件指定完整主键，复合主键使用 `AND`。删除最后一个 Hash 字段会删除该键。SQL 写入通过固定 Lua 脚本原子执行，需要 `EVAL` 及脚本所用命令的权限。

## Redis 命令

原生命令名忽略大小写，参数保留原文。支持单引号、双引号、空字符串及引号内转义。独立、未加引号的 `?` 是参数占位符，字面问号写作 `"?"`。原生参数不接受 NULL 或二进制值。

```text
SET demo:msg "hello world" EX 60
GET demo:msg
ZADD demo:rank 12.5 alice 18 bob
ZRANGE demo:rank 0 -1 WITHSCORES
SCAN 0 MATCH demo:* COUNT 100
```

| 类型 | 读取 | 写入 |
|---|---|---|
| 通用 | `PING ECHO DBSIZE TYPE EXISTS TTL PTTL SCAN` | `DEL UNLINK EXPIRE PEXPIRE PERSIST RENAME RENAMENX` |
| String | `GET MGET STRLEN GETRANGE` | `SET SETEX PSETEX SETNX MSET MSETNX APPEND INCR DECR INCRBY DECRBY` |
| Hash | `HGET HMGET HGETALL HLEN HEXISTS HKEYS HVALS HSTRLEN HSCAN` | `HSET HSETNX HDEL HINCRBY` |
| List | `LLEN LINDEX LRANGE` | `LPUSH RPUSH LSET LTRIM LREM LPOP RPOP` |
| Set | `SCARD SMEMBERS SISMEMBER SSCAN` | `SADD SREM` |
| Sorted Set | `ZCARD ZSCORE ZRANGE ZREVRANGE ZCOUNT ZSCAN` | `ZADD ZREM` |
| Stream | `XLEN` | — |

- **选项**　`PING` 不带参数，`LPOP`、`RPOP` 每次弹出一个元素。不支持 `SET ... GET` 和 `ZADD ... INCR`。`ZRANGE`、`ZREVRANGE` 按排名取范围，可加 `WITHSCORES`。
- **结果列**　标量返回 `value`，缺失值为 SQL NULL。`MGET` 返回 `key_name, value`，`HMGET` 和 `HGETALL` 返回 `field_name, value`。有序集合范围查询返回 `member` 和可选的 `score`。
- **游标**　扫描支持 `MATCH` 和 `COUNT`（1–10,000）。从 0 开始，逐页传回 `next_cursor`，直到返回 0。空页不代表结束。Cluster 的 `SCAN` 游标只能在同一 JDBC 连接中使用一次，请按字符串原样传回。
- **跨槽**　Cluster 支持跨槽 `MGET`、`EXISTS`、`DEL` 和 `UNLINK`，跨槽删除可能部分成功。`MSET`、`MSETNX`、`RENAME`、`RENAMENX` 必须同槽，可用 `order:{42}:state` 和 `order:{42}:total` 等共享标签。

## 执行计划

```sql
EXPLAIN SELECT member, score FROM redis_zsets
WHERE key_name = 'demo:rank' ORDER BY score DESC LIMIT 10;

EXPLAIN ANALYZE SELECT value, ttl FROM redis_strings
WHERE key_name IN ('order:{42}:state', 'order:{43}:state');
```

两种形式只接受 `SELECT`。`EXPLAIN` 生成静态计划。`EXPLAIN ANALYZE` 实际执行一次查询，返回统计结果集，不返回业务数据。按 `row_type` 阅读结果。

| 行类型 | 内容 |
|---|---|
| `PLAN` | 访问策略、主要 Redis 命令。实际执行后包含访问键数、检查行数、匹配行数、最终行数和总耗时 |
| `ROUTE` | 多分片查询按分片显示槽位、主节点、已知副本和键数。单分片信息直接显示在 PLAN 行 |
| `COMMAND` | 按 Lettuce 命令汇总逻辑调用次数和同步耗时。流水线 TTL 只统计次数 |

路由来自执行前的拓扑快照。`node` 表示槽所属主节点，实际读取可能由副本服务。逻辑调用次数不包含底层拆分和重试。

## 使用限制

- 驱动支持 JDBC 子集，使用自动提交。无事务回滚、跨库查询、JOIN、子查询、窗口函数或 DDL。批处理失败时，先前的写入可能已经生效。
- 查询结果在内存中构建。最多缓存 10,000 行、去重值或分组，文本预算约 32 MiB，SQL 扫描循环和条目合计预算为 100,000。单次 Redis 请求超时为 5 秒。
- 优先使用 `key_name = ?` 或 `IN` 缩小范围。未下推的排序可能在分页前触及上限。扫描不提供一致性快照。原生命令可能在检查结果大小前收到整个响应，读取大集合时优先使用游标或有界范围。
- 本地已在 Redis 7.4.2 验证四种模式、哨兵独立认证和 Sentinel、Cluster 切主。TLS、生产权限策略、大规模负载及客户端界面尚未完整验证。

## 测试与参考

`mvn test` 默认跳过未配置的集成测试。下列命令会在本机指定端口的独立测试库中创建和删除随机键。

```sh
mvn -Dredis.port=32768 test
```

[多节点配置与测试](docs/connections.zh.md) · [语法、结果列与执行统计](docs/dual-syntax.zh.md) · [测试源码](src/test/java/io/github/jilstingray/redis/jdbc)
