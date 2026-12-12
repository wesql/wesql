# WeSQL

WeSQL is a MySQL distribution with a compute-storage separation architecture.
Its SmartEngine storage engine stores persistent data in S3 or an S3-compatible
object store, while local disks act as cache.

## Active branches

WeSQL maintains two long-lived MySQL overlay branches in this repository:

- **`9.7` (primary active line — MySQL 9.7.2):** verified at
  [`1a8e73a8257d13204b7458890c311514a25a424e`](https://github.com/wesql/wesql/commit/1a8e73a8257d13204b7458890c311514a25a424e)
  (MySQL `mysql-9.7.2`, commit `008e09c2834b98143a8c067d4d225c90953050cf`).
  Includes SmartEngine CREATE/ALTER compatibility, object-store snapshot and
  binlog archive recovery, and opt-in synchronous remote commit
  (`binlog_archive_remote_commit=ON`, default `OFF`).
- **`8.0` (maintenance line — MySQL 8.0.46):** verified at
  [`3e29b88506974146f5ff1e6ed820ed794214e5ae`](https://github.com/wesql/wesql/commit/3e29b88506974146f5ff1e6ed820ed794214e5ae)
  (MySQL `mysql-8.0.46`, commit `0a7df2e4693d8f10901a26034ae6257699356e30`).
  Includes SmartEngine CREATE/ALTER compatibility and single-server
  asynchronous object-store archive/snapshot recovery.

## Try WeSQL locally (9.7 / MySQL 9.7.2)

The current developer path builds one writable WeSQL server from the verified
source overlay. No container image is recommended yet.

Prerequisites:

- Git
- A supported Linux build environment with a C++23-capable compiler and the
  MySQL 9.7.2 build dependencies (see
  `docs/mysql-9.7.2-archive-recovery-build-dependencies.md` on branch `9.7`)
- CMake 3, Make/Ninja, and Perl

```bash
git clone --branch mysql-9.7.2 --single-branch \
  https://github.com/mysql/mysql-server.git
git clone --branch 9.7 --single-branch \
  https://github.com/wesql/wesql.git wesql-overlay
git -C wesql-overlay checkout 1a8e73a8257d13204b7458890c311514a25a424e
git -C wesql-overlay archive HEAD | tar -x -C mysql-server

cd mysql-server
git apply --check patches/mysql-server-9.7.2.patch
git apply patches/mysql-server-9.7.2.patch

cmake -S . -B build \
  -DCMAKE_INSTALL_PREFIX="$PWD/install" \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DWITH_SSL=system \
  -DWITH_ROUTER=OFF \
  -DWITH_CLONE=ON \
  -DWITH_WESQL=ON \
  -DWITH_SMARTENGINE=ON
cmake --build build --parallel 2
cmake --install build
```

> **Building the `8.0` line (MySQL 8.0.46):** clone `mysql-8.0.46`, check out
> `wesql/wesql` branch `8.0` at `3e29b88506974146f5ff1e6ed820ed794214e5ae`,
> apply `patches/mysql-server-8.0.46.patch`, and pass `-DDOWNLOAD_BOOST=1` and
> `-DWITH_BOOST="$PWD/boost"` to `cmake`.

See the [full source-build quick start](https://wesql.io/docs/tutorial/standalone)
for OS packages, single-server initialization, connection, restart, and
troubleshooting.

> **Availability, durability, and compatibility boundaries:**
> - **Single writable server:** WeSQL does not compile the former
>   `raft_replication` plugin and does not provide built-in multi-node high
>   availability or automatic failover.
> - **Default asynchronous archive vs. opt-in remote commit (`9.7`):** by
>   default (`binlog_archive_remote_commit=OFF`), object-store binlog archiving
>   is asynchronous and is not a zero-loss guarantee. On `9.7`, enabling
>   `binlog_archive_remote_commit=ON` at startup (together with `serverless=ON`
>   and `binlog_archive=ON`) commits immutable binlog segments, manifests, and
>   a conditional `HEAD` CAS in object storage before acknowledging client
>   transactions so acknowledged transactions survive full local state loss
>   when recovered from object storage.
> - **SmartEngine DDL compatibility:** on both `9.7` and `8.0`, WeSQL
>   automatically remaps `utf8mb4_unicode_ci` and `utf8mb4_unicode_520_ci` on
>   indexed SmartEngine string columns to `utf8mb4_0900_ai_ci` and strips
>   `FOREIGN KEY` constraints from SmartEngine tables with client warnings and
>   server error-log entries (InnoDB tables are unchanged). SmartEngine does
>   not enforce foreign keys or `ON DELETE CASCADE`, and still does not support
>   full-text indexes, spatial types, or generated columns. Review the
>   [compatibility limits](https://wesql.io/docs/usage/compatibility) before
>   migrating an application.

## Learn more

- [Introduction](https://wesql.io/docs/introduction)
- [Architecture](https://wesql.io/docs/architecture)
- [Tutorials](https://wesql.io/docs/tutorial)
- [Build from source](https://wesql.io/docs/tutorial/binary/install)

## Community

Join our [Discord](https://discord.com/channels/1308609231498510427/1308609231498510430) to discuss features, get help, and connect with other users.

## Licensing

Portions Copyright (c) 2024, ApeCloud Inc Holding Limited. WeSQL is specifically available only under version 2 of the GNU General Public License (GPLv2). (I.e. Without the "any later version" clause.) This is inherited from MySQL. Please see the README file in the MySQL distribution for more information.
