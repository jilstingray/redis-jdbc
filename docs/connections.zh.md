# Redis JDBC 连接配置

**简体中文** · [English](connections.md)

[项目首页](../README.zh.md) · [SQL 与 Redis 命令](dual-syntax.zh.md)

在 DBeaver 或 CloudBeaver 中选择通用 JDBC 驱动，加载完整的 `redis-jdbc-0.1.0.jar`，驱动类填写 `io.github.jilstingray.redis.jdbc.RedisDriver`。多节点连接使用完整 URL 输入方式，避免客户端把地址列表当成单个主机名。旧数据源更新 JAR 后需要重建连接。

## 直连

```text
jdbc:redissql://127.0.0.1:6379/0
jdbc:redissql://redis.example.com:6380/3
jdbc:redissql://[::1]:6379/0
```

直连始终访问指定节点，不进行读写分离或主节点发现。直连副本时建议使用只读账号和 JDBC 属性 `readOnly=true`。直连 URL 不接受查询参数。

## MasterReplica

```text
jdbc:redissql:masterreplica://redis-a:6379/2
jdbc:redissql:masterreplica://redis-a:6379,redis-b:6379/2?readFrom=replicaPreferred
```

- 一个数据节点地址时，Lettuce 从该节点发现主从关系。服务端公布的其他地址必须可以从运行 JDBC 驱动的主机访问。
- 两个或更多数据节点地址时，使用固定节点列表并查询角色。地址顺序不指定主节点。请列出同一复制组的主节点和副本，不要混入其他复制组。
- MasterReplica 负责连接和读写路由，不进行选主。主从关系发生变化后应重连。如需自动跟随主节点切换，请使用 Sentinel。

## Sentinel

```text
jdbc:redissql:sentinel://s1:26379,s2:26379,s3:26379/0?master=mymaster
jdbc:redissql:sentinel://s1,s2,s3/3?master=orders&readFrom=replicaPreferred
```

地址列表填写哨兵地址，默认端口 26379。路径指定数据节点的逻辑库，默认 0。`master` 必填，对应哨兵监控的服务名称，例如 `sentinel monitor orders ...` 中的 `orders`。名称支持英文字母、数字、点、下划线和连字符。也可在 JDBC 属性中指定该名称。

Lettuce 从哨兵获取主节点与副本，并监听拓扑变化。切主期间可能出现短暂错误，写入超时后应先核对结果，避免重复执行 INCR 等非幂等操作。连接必须能够访问哨兵和它返回的数据节点地址。

以下示例从环境变量读取两套独立的 ACL 凭据。示例假定已提供四个变量。未启用认证的一侧应省略相应属性。

```java
Properties props = new Properties();
props.setProperty("user", System.getenv("REDIS_USER"));
props.setProperty("password", System.getenv("REDIS_PASSWORD"));
props.setProperty("sentinelUser", System.getenv("SENTINEL_USER"));
props.setProperty("sentinelPassword", System.getenv("SENTINEL_PASSWORD"));
String url = "jdbc:redissql:sentinel://s1:26379,s2:26379/0?master=orders";
try (Connection c = DriverManager.getConnection(url, props);
     Statement s = c.createStatement();
     ResultSet rs = s.executeQuery("PING")) {
    if (rs.next()) System.out.println(rs.getString(1));
}
```

## Cluster

```text
jdbc:redissql:cluster://r1:7000,r2:7000,r3:7000/0
jdbc:redissql:cluster://r1:7000,r2:7000/0?readFrom=replicaPreferred
```

指定一个或多个集群种子节点的数据端口，建议提供多个地址。仅支持 DB 0，省略路径等同于 /0。Lettuce 根据槽位路由，处理 MOVED 和 ASK，启用自适应拓扑刷新及 30 秒周期刷新。集群公布的节点地址必须可达，种子地址不能替代其他分片的地址。

| 操作 | 集群行为 |
|---|---|
| SQL 单 Key 点查和写入 | 根据 Key 路由。SQL 写入的 Lua 脚本只访问一个 Key |
| SQL 全表查询 | 按分片遍历、去重，汇总后进行本地过滤、分组和排序。沿用查询预算，不提供跨分片快照 |
| MGET、EXISTS | 支持跨槽。MGET 保留请求顺序、重复键和缺失项 |
| DEL、UNLINK | 按槽拆分并累计数量，跨槽操作不具备整体原子性，失败时可能部分生效 |
| MSET、MSETNX、RENAME、RENAMENX | 必须同槽，跨槽时驱动在发送前返回 CROSSSLOT 和 SQLState 0A000 |
| DBSIZE | 汇总各主分片的键数 |
| SCAN | 一次返回一页，自动跨分片继续。同一 JDBC 连接最多保留 64 个未完成游标 |

使用共同的哈希标签让多个键位于同一槽。以下命令分别执行。

```text
MSET order:{42}:state paid order:{42}:total 100
MGET order:{42}:state order:{42}:total
SCAN 0 MATCH order:* COUNT 100
```

集群 SCAN 的 next_cursor 是驱动生成的数字字符串。请在同一 JDBC 连接内原样传回，避免经浮点数转换造成精度损失。每个续页游标使用一次，返回 0 才代表全部结束。空页也可能携带非零游标。断开连接、游标被淘汰或拓扑变化导致续页失败时，从 0 重新开始并按键去重。HSCAN、SSCAN 和 ZSCAN 在单个 Key 所属分片执行。

## 参数与优先级

数据端口默认为 6379。每个连接绑定一个数据库，禁止用 Redis SELECT 切库。拓扑 URL 只支持下表中的 master 和 readFrom 查询参数，同名 URL 参数优先于 JDBC 属性。不要将账号或密码写入 URL。IPv6 地址使用方括号。

| 参数 | 默认值 | 位置与用途 |
|---|---|---|
| master | 无 | Sentinel URL 或 JDBC 属性，监控服务名 |
| readFrom | master | 三种拓扑 URL 或 JDBC 属性，选择读取节点 |
| user、password | 空 | JDBC 属性，数据节点凭据 |
| sentinelUser、sentinelPassword | 空 | 仅 Sentinel JDBC 属性，不自动沿用数据节点密码 |
| ssl | false | JDBC 属性，对该连接的所有节点启用 TLS，包括哨兵 |
| syntax | auto | JDBC 属性，auto 自动识别 SQL 和命令，sql 仅允许 SQL |
| readOnly | false | JDBC 属性，初始只读标记，可用 Connection.setReadOnly 修改 |

| readFrom | 读取策略 |
|---|---|
| master | 读主节点，默认值，适合写后立即读取 |
| masterPreferred | 优先读主节点，主节点不可用时允许读副本 |
| replica | 只选择副本处理可路由的读请求，没有可用副本时可能报错 |
| replicaPreferred | 优先读副本，必要时回退到主节点 |

读策略不限制写入，写命令仍发往主节点。副本存在复制延迟。DBSIZE 等集群管理类操作可能直接访问主节点。readOnly 只限制当前 JDBC 连接的写操作，不替代服务端 ACL。按部署配置开放拓扑发现、角色查询和哨兵事件订阅所需权限。

## 验证

以下命令仅用于独立测试环境。测试会创建和删除随机键。按实际地址设置参数，未提供相应系统属性时跳过该模式的集成测试。

```sh
mvn -Dredis.port=43879 \
  '-Dredis.masterreplica.url=jdbc:redissql:masterreplica://127.0.0.1:43879,127.0.0.1:43880/2?readFrom=replica' \
  '-Dredis.sentinel.url=jdbc:redissql:sentinel://127.0.0.1:43881,127.0.0.1:43882/3?master=demo' \
  '-Dredis.cluster.url=jdbc:redissql:cluster://127.0.0.1:43900,127.0.0.1:43901/0' package
```

本机 Redis 7.4.2 已验证主从路由、独立哨兵 ACL 认证和三主三副本集群。另用同一个 JDBC 连接分别在 Sentinel 与 Cluster 受控切主、切回后读写。未验证 TLS、网络分区、生产环境权限策略或宿主客户端界面。
