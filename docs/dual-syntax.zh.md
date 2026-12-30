# SQL 与 Redis 命令

**简体中文** · [English](dual-syntax.md)

[项目首页](../README.zh.md) · [连接配置](connections.zh.md)

SQL 和 Redis 命令共享同一个 Lettuce 逻辑连接，默认 JDBC 属性为 `syntax=auto`。单机 URL 为 `jdbc:redissql://127.0.0.1:6379/0`，其他模式见[连接配置](connections.zh.md)。通过 Properties 设置 `syntax=sql` 可禁用原生命令。升级时请注意，默认模式允许 Redis 写操作。需要限制写入时，应同时配置 Redis ACL。

## JDBC 调用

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

- 每次调用仅执行一条语句，可带末尾分号。允许前导 SQL 行注释和块注释。按首词匹配命令白名单，命令名忽略大小写，其他输入交给 SQL 解析器。SQL 出错不会重试原生命令。逻辑库由 URL 指定，禁止 Redis SELECT 切库。
- 原生命令支持单引号、双引号、空串和引号内的转义（反斜杠、引号、换行、回车、制表符）。独立且未加引号的 `?` 是占位符，按位置绑定为一个参数。引用字面问号请写 `"?"`。不支持 NULL 和二进制参数。
- 原生命令统一返回 ResultSet，更新计数为 -1，禁止 executeUpdate、executeLargeUpdate 和批处理。只读连接会在发送写命令前拒绝执行。SQL 写入仍可通过 executeUpdate 获取更新计数。
- 原生命令遵循 Redis 语义。例如 SET 默认覆盖已有键并清除旧 TTL，SQL INSERT 检查重复主键，SQL UPDATE 更新字符串时保留 TTL。

## 支持的 68 条命令

| 类别 | 只读 | 写入 |
|---|---|---|
| 通用 | PING、ECHO、DBSIZE、TYPE、EXISTS、TTL、PTTL、SCAN | DEL、UNLINK、EXPIRE、PEXPIRE、PERSIST、RENAME、RENAMENX |
| String | GET、MGET、STRLEN、GETRANGE | SET、SETEX、PSETEX、SETNX、MSET、MSETNX、APPEND、INCR、DECR、INCRBY、DECRBY |
| Hash | HGET、HMGET、HGETALL、HLEN、HEXISTS、HKEYS、HVALS、HSTRLEN、HSCAN | HSET、HSETNX、HDEL、HINCRBY |
| List | LLEN、LINDEX、LRANGE | LPUSH、RPUSH、LSET、LTRIM、LREM、LPOP、RPOP |
| Set | SCARD、SMEMBERS、SISMEMBER、SSCAN | SADD、SREM |
| Sorted Set | ZCARD、ZSCORE、ZRANGE、ZREVRANGE、ZCOUNT、ZSCAN | ZADD、ZREM |
| Stream | XLEN | — |

PING 无参数，LPOP/RPOP 每次只弹出一个元素。SET 不支持 GET 选项，ZADD 不支持 INCR。ZRANGE/ZREVRANGE 支持按排名指定起止位置及可选 WITHSCORES。扫描支持 MATCH 和 COUNT，COUNT 在 1 到 10000 之间。其他参数约束由驱动或 Redis 校验，命令可用性取决于服务端版本及权限。

## 结果集

| 命令 | 列 |
|---|---|
| 状态、整数、字符串、ZSCORE | value，分别使用 VARCHAR、BIGINT、VARCHAR、DOUBLE。缺失值为 SQL NULL |
| MGET | key_name、value，保留输入顺序和重复键 |
| HMGET、HGETALL | field_name、value |
| HKEYS、HVALS、LRANGE、SMEMBERS | 每项一行 value |
| ZRANGE、ZREVRANGE | member，WITHSCORES 追加 score |
| SCAN、HSCAN、SSCAN、ZSCAN | next_cursor 加相应的 key_name、field_name/value、member 或 member/score |

Cluster 的 SCAN 返回当前 JDBC 连接专用的一次性数字游标，必须按字符串原样传回同一连接。跨槽 MSET、MSETNX、RENAME、RENAMENX 会在执行前拒绝。详见[集群跨槽规则](connections.zh.md#cluster)。

扫描从游标 0 开始，下一次传入返回的 next_cursor，直到返回字符串 0。空页也会返回一行游标，数据列为 NULL。若单页超过 JDBC maxRows 则报错，避免截断后漏项。大集合优先使用游标或有界范围查询。原生命令结果集最多 10,000 行、文本约 32 MiB，完整响应可能先占用更多内存。

## SQL 查询示例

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

## SQL 表达式与分组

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

- 支持单表 SELECT、列别名、DISTINCT、AND/OR、比较、[NOT] IN、[NOT] LIKE、[NOT] BETWEEN、IS [NOT] NULL、算术运算、搜索式 CASE WHEN、COALESCE、UPPER、LOWER、TRIM、LENGTH 和 CONCAT。LENGTH 按 Unicode 码点计数。文本按 Java 字符串顺序比较。
- GROUP BY 接受源列。分组以外的投影列必须聚合，SUM 和 AVG 要求数值参数。HAVING 与 ORDER BY 可用投影别名。支持 LIMIT n OFFSET m 及 LIMIT m,n。无 GROUP BY 时聚合整个匹配集。暂不支持 JOIN、子查询、窗口函数和 DDL。
- TTL(key_name) 和 TYPE(key_name) 分别读取当前虚拟表中的 ttl 和 key_type 列，仅在表有对应列时可用。需要同时读取二者时使用 redis_keys。
- SQL 写入仍要求完整主键，UPDATE 和 DELETE 仅接受主键等值条件及其 AND 组合。redis_lists、redis_sets、redis_zsets 仅供 SQL 查询，原生写命令仍可用。

## 查看执行计划

```sql
EXPLAIN SELECT member, score FROM redis_zsets
WHERE key_name='demo:rank' ORDER BY score DESC LIMIT 10;
```

普通 EXPLAIN 只生成计划，不执行目标查询。EXPLAIN ANALYZE 会实际执行一次 SELECT，返回统计结果集，丢弃业务结果。两种形式都支持 PreparedStatement 参数，只接受单条 SELECT，禁止写语句和原生命令。分析会遵循原查询的只读保护、超时、取消检查和资源预算。对大库建议先看静态计划，再考虑实际执行。

```sql
EXPLAIN ANALYZE SELECT value, ttl FROM redis_strings
WHERE key_name IN ('order:{42}:state','order:{43}:state');

EXPLAIN ANALYZE SELECT COUNT(*) FROM redis_hashes WHERE key_name='demo:h';
```

### 如何读取结果

首行始终为 PLAN。原有前四列 operation、redis_command、key_name、processing 保持顺序，分别表示访问方式、计划主命令、单键条件和处理步骤。后续行按 row_type 区分。使用 JDBC 时应遍历整个结果集。静态计划中的实测字段为 NULL，实际执行且未访问 Redis 时调用次数为 0。

| row_type | 含义 |
|---|---|
| PLAN | 整条查询的计划和总统计。仅涉及一个分片时，路由信息也在这一行 |
| ROUTE | 涉及多个主分片时，每个计划分片一行。可对比 planned_keys 与 keys_visited |
| COMMAND | 仅 ANALYZE 返回。按实际调用的 Lettuce 命令汇总次数和耗时，包含 TYPE、SCAN 等辅助调用 |

| 统计字段 | 口径 |
|---|---|
| planned_keys | 去重后的点查键数。扫描时未知，显示 NULL |
| keys_visited | 实际进入点查或提交给 MGET 的键数，包含缺失键。批量预取可能多于最终输出，扫描时不代表 Redis 内部检查的键数 |
| rows_examined | 交给本地 WHERE 条件判断的虚拟表行数 |
| rows_matched | 通过 WHERE 的行数，在聚合、去重和本地分页之前。下推的 COUNT(*) 直接使用 Redis 返回的基数，因此可以出现 examined 为 0 而 matched 大于 0。排名分页下推时只统计取回的页 |
| actual_rows | 目标 SELECT 完成聚合、HAVING、去重和分页后的结果行数。例如 COUNT(*) 即使计数为 0，通常也返回一行 |
| redis_calls | 驱动发起的逻辑调用次数。跨槽 MGET 计一次，Lettuce 内部分片、网络重试和重定向不单独计数 |
| time_ms | PLAN 为执行 SELECT 至生成业务结果集的耗时，不包含解析、规划和报告生成。COMMAND 为同类同步调用累计耗时。流水线 TTL 只统计提交次数，单独耗时为 NULL。各行时间不能相加 |

### 集群路由

mode 对应 DIRECT、MASTER_REPLICA、SENTINEL 或 CLUSTER。routing 在直连和主从类连接上分别为 DIRECT 和 ROLE_BASED，后者不填具体节点。Cluster 使用驱动缓存的拓扑快照和 UTF-8 Key 计算 Redis 哈希槽，支持共享哈希标签。单槽为 SINGLE_SLOT，一个主分片内的多个槽为 MULTI_SLOT，跨主分片点查为 MULTI_SHARD，遍历全体分片为 ALL_SHARDS。

- slot 是槽号或压缩范围，例如 `3300,7365-7367`。扫描显示分片负责的完整计划范围，LIMIT 提前结束时可能有分片未访问。
- node 是槽所属主节点的地址，replica_nodes 为该主节点的已知副本列表，read_from 为连接读取策略。多分片时这些地址位于 ROUTE 行。拓扑缺失时地址可能为 NULL。
- 路由信息来自执行前的拓扑。副本选择、重定向或故障切换可能改变实际处理请求的节点。keys_visited 按快照中的槽归属分组，不提供网络逐跳追踪。分享报告前请检查键名和节点地址是否适合公开。

### 优化器选择

| 查询条件 | 主要访问方式 |
|---|---|
| String 的 key_name IN 常量或绑定值列表 | 分批 MGET，若需要 ttl 则对命中项异步流水线读取 TTL |
| Hash 的 field_name 等值或 IN 列表 | HGET 或分批 HMGET |
| 单个集合 Key 的简单 COUNT(*)，无额外筛选、分组、排序 | HLEN、LLEN、SCARD 或 ZCARD |
| 单个 ZSet Key，只按 score 排序并限定最多 10,000 行，无其他筛选或去重 | ZRANGE 或 ZREVRANGE，下推 OFFSET 和 LIMIT |
| ZSet 的 score BETWEEN 常量或绑定值 | 分页 ZRANGEBYSCORE |
| 其他情况 | 按类型扫描或点查，再计算剩余条件 |

优化器不会单独提取 OR 分支作为扫描范围。普通排序、去重和分组在内存中完成，最多缓存 10,000 行、去重值或分组，文本预算约 32 MiB。扫描不提供一致性快照。

## 维护 SQL 方言

[RedisSql.g4](../src/main/antlr4/io/github/jilstingray/redis/jdbc/parser/RedisSql.g4) 定义语法。Maven 的 generate-sources 阶段生成 Lexer、Parser 和 Visitor，生成文件位于 target 下。SqlAstBuilder 将解析树转为独立的 Ast 记录。PreparedStatement 复用语法树，每次执行重新绑定参数。Sql 和 Expressions 负责语义校验，QueryPlanner 选择访问方式，Engine 通过 Lettuce 读取数据，QueryResults 完成分组、投影和分页。原生命令仍走 NativeCommand。

DBeaver 和 CloudBeaver 可能在 JDBC 调用前进行分句或 SQL 检查。本项目的测试覆盖 JDBC 层，未验证宿主编辑器与审批流程。
