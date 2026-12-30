# Redis JDBC connection settings

[简体中文](connections.zh.md) · **English**

[Project home](../README.md) · [SQL and Redis commands](dual-syntax.md)

In DBeaver or CloudBeaver, configure a generic JDBC driver with the bundled `redis-jdbc-0.1.0.jar` and set the driver class to `io.github.jilstingray.redis.jdbc.RedisDriver`. For multiple nodes, enter the full URL so the client preserves the address list. After replacing the driver JAR, reconnect existing data sources.

## Direct connections

```text
jdbc:redissql://127.0.0.1:6379/0
jdbc:redissql://redis.example.com:6380/3
jdbc:redissql://[::1]:6379/0
```

A direct connection sends all reads and writes to the specified node. It does not discover the primary or distribute reads. When connecting directly to a replica, use a read-only account and set the JDBC property `readOnly=true`. Direct URLs do not accept query parameters.

## MasterReplica

```text
jdbc:redissql:masterreplica://redis-a:6379/2
jdbc:redissql:masterreplica://redis-a:6379,redis-b:6379/2?readFrom=replicaPreferred
```

- With one address, Lettuce discovers the primary and replicas from that data node. The host running the JDBC driver must be able to reach the addresses Redis advertises.
- With two or more addresses, Lettuce checks the roles of the listed nodes and uses only those nodes. List the primary and replicas of a single replication group in any order.
- MasterReplica routes reads and writes but does not elect a primary. Reconnect after roles change. Use Sentinel to follow primary changes automatically.

## Sentinel

```text
jdbc:redissql:sentinel://s1:26379,s2:26379,s3:26379/0?master=mymaster
jdbc:redissql:sentinel://s1,s2,s3/3?master=orders&readFrom=replicaPreferred
```

List the Sentinel addresses. The default Sentinel port is 26379. The URL path selects the logical database on the data nodes and defaults to 0. Set `master` in the URL or JDBC properties to the monitored service name. For example, use `orders` for a service configured with `sentinel monitor orders ...`. The name can contain ASCII letters, digits, periods, underscores, and hyphens.

Lettuce asks Sentinel for the primary and replicas and listens for topology changes. The JDBC host must be able to reach both the Sentinels and the data nodes they report. Requests can fail briefly during failover. If a write times out, check whether it took effect before retrying a non-idempotent command such as `INCR`.

The following example reads separate ACL credentials for the data nodes and Sentinels. It assumes all four environment variables are set. If either service does not require authentication, omit the corresponding properties.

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

Provide the data ports of one or more seed nodes. Multiple seeds improve availability at connection time. Cluster supports only DB 0, so omitting the path is equivalent to specifying `/0`. Lettuce routes by hash slot, handles `MOVED` and `ASK` redirects, and refreshes the topology both adaptively and every 30 seconds. The JDBC host must also be able to reach the other nodes advertised by the cluster.

| Operation | Cluster behavior |
|---|---|
| Single-key SQL lookups and writes | Route by key. Each SQL write uses a Lua script that accesses a single key |
| Full SQL scans | Visit shards, deduplicate keys, and apply filtering, grouping, and sorting locally. Query limits still apply. There is no consistent snapshot across shards |
| `MGET`, `EXISTS` | Support multiple slots. `MGET` preserves request order, duplicate keys, and missing entries |
| `DEL`, `UNLINK` | Split requests by slot and sum the counts. Cross-slot deletes can partially succeed |
| `MSET`, `MSETNX`, `RENAME`, `RENAMENX` | Require all keys to share a slot. The driver rejects cross-slot requests with `CROSSSLOT` and SQLState `0A000` before sending them |
| `DBSIZE` | Sum the key counts from all primary shards |
| `SCAN` | Return one page at a time and continue across shards. A JDBC connection can retain up to 64 unfinished cursors |

Use a shared hash tag to place related keys in the same slot. Run each command separately.

```text
MSET order:{42}:state paid order:{42}:total 100
MGET order:{42}:state order:{42}:total
SCAN 0 MATCH order:* COUNT 100
```

Cluster `SCAN` returns a driver-generated numeric string in `next_cursor`. Pass it back unchanged on the same JDBC connection. Converting it to a floating-point number can lose precision. Each continuation token is single-use. Stop only when the cursor is `0`, even if a page contains no keys.

If the connection closes, a cursor is evicted, or a topology change interrupts the scan, restart at `0` and deduplicate by key. `HSCAN`, `SSCAN`, and `ZSCAN` run on the shard that owns the given key.

## Properties and precedence

The default data port is 6379. Each connection uses one database. You cannot switch databases with Redis `SELECT`. Only `master` and `readFrom` can appear as URL query parameters, in the modes listed below. URL values take precedence over JDBC properties with the same name. Keep credentials out of URLs. Enclose IPv6 addresses in square brackets.

| Property | Default | Where to set it and what it controls |
|---|---|---|
| `master` | None | Sentinel URL or JDBC property. Required monitored service name |
| `readFrom` | `master` | MasterReplica, Sentinel, or Cluster URL or JDBC property. Selects the read policy |
| `user`, `password` | Empty | JDBC properties for data node credentials |
| `sentinelUser`, `sentinelPassword` | Empty | Sentinel-only JDBC properties. The driver does not reuse the data node password |
| `ssl` | `false` | JDBC property. Enable TLS for all nodes, including Sentinels |
| `syntax` | `auto` | JDBC property. `auto` recognizes SQL and native commands. `sql` accepts SQL only |
| `readOnly` | `false` | JDBC property. Set the initial read-only flag. Change it with `Connection.setReadOnly` |

| `readFrom` | Read policy |
|---|---|
| `master` | Read from the primary. This is the default and is suitable for reads immediately after writes |
| `masterPreferred` | Prefer the primary and allow replicas when the primary is unavailable |
| `replica` | Route eligible reads only to replicas. Reads may fail if no replica is available |
| `replicaPreferred` | Prefer replicas and fall back to the primary when necessary |

The read policy does not block writes. Writes still go to the primary. Replicas can lag, and cluster operations such as `DBSIZE` may contact primaries directly. The `readOnly` flag applies only to the current JDBC connection. Enforce permissions with server-side ACLs and grant the privileges needed for topology discovery, role checks, and Sentinel event subscriptions.

## Verification

Use dedicated test instances. The tests create and delete random keys. Replace the addresses with your own. Maven skips the integration tests for any mode whose system property is absent.

```sh
mvn -Dredis.port=43879 \
  '-Dredis.masterreplica.url=jdbc:redissql:masterreplica://127.0.0.1:43879,127.0.0.1:43880/2?readFrom=replica' \
  '-Dredis.sentinel.url=jdbc:redissql:sentinel://127.0.0.1:43881,127.0.0.1:43882/3?master=demo' \
  '-Dredis.cluster.url=jdbc:redissql:cluster://127.0.0.1:43900,127.0.0.1:43901/0' package
```

Local testing with Redis 7.4.2 covered primary/replica routing, separate Sentinel ACL credentials, and a cluster with three primaries and three replicas. Tests also verified reads and writes on an existing JDBC connection after controlled failover and failback in both Sentinel and Cluster. TLS, network partitions, production permission policies, and client interfaces have not been tested.
