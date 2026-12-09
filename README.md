# Database migration


> ## ⚠️ Please note
>
> This is an **open source project** and is **not officially supported by Exasol**. We are happy to help
> wherever we can, but — since this is not an official Exasol product — **we cannot give any guarantees**.

## Table of Contents
1. [Overview](#overview)
2. [Migration source:](#migration-source)
    * [Azure Blob Storage](#azure-blob-storage)
    * [ClickHouse](#clickhouse)
    * [CSV](#csv)
    * [Db2](#db2)
    * [Exasol](#exasol)
    * [Google BigQuery](#google-bigquery)
    * [MariaDB](#mariadb)
    * [MySQL](#mysql)
    * [Netezza](#netezza)
    * [Oracle](#oracle)
    * [PostgreSQL](#postgresql)
    * [Redshift](#redshift)
    * [S3](#s3)
    * [SAP HANA](#sap-hana)
    * [Snowflake](#snowflake)
    * [SQL Server](#sql-server)
    * [Teradata](#teradata)
    * [Vectorwise](#vectorwise)
    * [Vertica](#vertica)
    
3. [Post-load optimization](#post-load-optimization)
4. [Delta import](#delta-import)
5. [Long statements in SQL clients](#long-statements-in-sql-clients)


## Overview

This project contains SQL scripts for automatically importing data from various data management systems into Exasol.

You'll find SQL scripts which you can execute on Exasol to load data from certain databases or
database management systems. The scripts try to extract the meta data from the source system and create the appropriate IMPORT statements automatically so that you don't have to care about table names, column names and types.

If you want to optimize existing scripts or create new scripts for additional systems, we would be very glad if you share your work with the Exasol user community.

## Migration source

### Azure Blob Storage

The script [azure_blob_storage_to_exasol.sql](azure_blob_storage_to_exasol.sql) looks different than the other import scripts. It's made to load data from Azure Blob Storage in parallel and needs some preparation before you can use it. See [our documentation](https://docs.exasol.com/loading_data/loading_data_from_amazon_s3_in_parallel.htm) for detailed instructions.
If you just want to import a single file, see 'Import from [CSV](#csv)'.


### ClickHouse

The [clickhouse_to_exasol.sql](clickhouse_to_exasol.sql) script generates the statements to migrate a **ClickHouse**
database (verified on ClickHouse 26.6) to Exasol v8. It runs on the **target** Exasol database, reads the **source**
metadata through a JDBC connection (the native `system.columns` / `system.tables` catalog) and **returns** the
statements to recreate and load the source. It changes nothing itself — you review the output and run it, in the
order returned. A ClickHouse **database** maps to an Exasol schema.

**Step by step**
* **Install** the script on the **target** database (run [clickhouse_to_exasol.sql](clickhouse_to_exasol.sql) once;
  it creates `DATABASE_MIGRATION.CLICKHOUSE_TO_EXASOL`).
* **Install the ClickHouse JDBC driver in BucketFS** — **required before the connection can be created:**
    1. Download the ClickHouse JDBC driver from Maven. You **must** take the **`-all-dependencies`** jar
       (`clickhouse-jdbc-x.x.x-all-dependencies.jar`), which bundles everything the driver needs:
       [com.clickhouse:clickhouse-jdbc](https://mvnrepository.com/artifact/com.clickhouse/clickhouse-jdbc). ClickHouse's
       driver documentation: [ClickHouse JDBC](https://clickhouse.com/docs/integrations/language-clients/java/jdbc).
    2. Create a plain-text `settings.cfg` with exactly this content:
       ```
       DRIVERNAME=CLICKHOUSE
       DRIVERMAIN=com.clickhouse.jdbc.Driver
       PREFIX=jdbc:clickhouse:
       NOSECURITY=YES
       FETCHSIZE=100000
       INSERTSIZE=-1
       ```
    3. Upload both `clickhouse-jdbc-x.x.x-all-dependencies.jar` and `settings.cfg` to BucketFS (Exasol "add a JDBC
       driver": [on-premise guide](https://docs.exasol.com/db/latest/administration/on-premise/manage_drivers/add_jdbc_driver.htm)
       · [SaaS guide](https://docs.exasol.com/db/latest/administration/manage_drivers/add_jdbc_driver.htm)).
       On-premise example (set `WRITE_PW` and `DATABASE_NODE_IP`):
       ```bash
       curl -k -X PUT -T settings.cfg                              https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/clickhouse/settings.cfg
       curl -k -X PUT -T clickhouse-jdbc-0.9.8-all-dependencies.jar https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/clickhouse/clickhouse-jdbc-0.9.8-all-dependencies.jar
       ```
* **Create a connection** on the target pointing at the ClickHouse source (the JDBC driver uses the HTTP port,
  default `8123`; the native/TCP port is `9000`). A ready-to-edit `CREATE CONNECTION` example and a connection test
  are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the CONSTRAINT
  STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.CLICKHOUSE_TO_EXASOL(
    'CLICKHOUSE_JDBC',  -- CONNECTION_NAME: JDBC connection to the ClickHouse source
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted (ClickHouse is case-sensitive - use false if names differ only by case)
    '%',                -- SCHEMA_FILTER: source database(s): 'mydb', 'app_%', '%' (all; system databases always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'my_table', 'my_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source ClickHouse database name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; the sort-key PRIMARY KEY kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (key enabled = Exasol re-validates the data; may fail on duplicate sort-key values)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate ClickHouse comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views (View/MaterializedView) as a commented manual-review section; false => skip
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; > 36 digits -> DECIMAL(36,s)), 'DOUBLE' (~15 digits) or 'VARCHAR' (lossless text) for Int128/256, UInt128/256 and Decimal with precision > 36
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a String/FixedString value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build "<table>_MIG_CHK" metric tables + a "<schema>_MIG_CHK" summary (source vs target) for post-load validation
);
```

This script generates, in this order: `CREATE SCHEMA` / `CREATE TABLE` (every type mapped, plus `NOT NULL` and
`DEFAULT`s, and the `PRIMARY KEY` derived from the ClickHouse sort key, created disabled, composite supported); table
& column `COMMENT`s; the `IMPORT`s; a **CONSTRAINT STATE** section to run after the load; the source views as a
**commented** review section; and (with `CHECK_MIGRATION`) a **DATA VALIDATION** section. ClickHouse has no foreign
keys, so none are generated.

**Data types & limitations.** *Every* ClickHouse type was CREATE-probed live; all are covered (no silent drops).
`Int8`/`Int16`/`Int32`/`Int64` → `DECIMAL(3/5/10/19,0)`; `UInt8`/`UInt16`/`UInt32`/`UInt64` → `DECIMAL(3/5/10/20,0)`;
`Int128`/`Int256`/`UInt128`/`UInt256` → `DECIMAL(36,0)` (more than 36 digits → `DECIMAL_OVERFLOW`); `Decimal(P,S)`
(incl. `Decimal32/64/128/256`) → `DECIMAL(P,S)` (`P > 36` → `DECIMAL_OVERFLOW`); `Float32`/`Float64`/`BFloat16` →
`DOUBLE`. `String` → `VARCHAR(2000000)`; `FixedString(n)` → `VARCHAR(n)`. `Date`/`Date32` → `DATE`; `DateTime` (with or
without a timezone) → `TIMESTAMP(0)`; **`DateTime64(p)`** → `TIMESTAMP(min(p,9))` (full sub-second fidelity preserved,
verified to the nanosecond); the transferred value is the wall-clock instant. `Bool` → `BOOLEAN`. `UUID` → `CHAR(36)`;
`Enum8`/`Enum16` → `VARCHAR` (the enum **label**); `IPv4`/`IPv6` → `VARCHAR(45)`. The complex types
`Array`/`Tuple`/`Map`/`Nested`/`JSON`/`Variant`/`Dynamic` and the geo types (`Point`/`Ring`/`Polygon`/`MultiPolygon`/
`LineString`/`MultiLineString`) → `VARCHAR(2000000)` holding ClickHouse's own text form. `Nullable(T)` and
`LowCardinality(T)` are unwrapped to `T`; `SimpleAggregateFunction(f,T)` migrates its stored value as `T`;
`AggregateFunction` (opaque binary aggregation state) is migrated as `NULL` with a note. A `VARCHAR(2000000)` catch-all
covers anything unexpected. The IMPORT **fails loudly rather than corrupting data** when a value needs more than 36
digits under `DECIMAL_OVERFLOW='CAP'`, or when a `String`/`FixedString` value exceeds 2,000,000 characters (unless
`TRUNCATE_LONG_STRINGS=true`). **Always excluded** (only real user data): the ClickHouse system databases `system`,
`information_schema`, `INFORMATION_SCHEMA`. Not migrated (out of scope): indexes, projections, TTL rules, ClickHouse
partitioning/sharding (physical/distribution-oriented; no value-based Exasol equivalent), row policies, dictionaries,
materialized-view logic.

**Constraints & engines.** ClickHouse's `PRIMARY KEY` / `ORDER BY` is a **non-unique, non-enforced** sort key; its
columns are migrated as an Exasol `PRIMARY KEY` created disabled (useful optimizer/BI metadata) and set afterwards per
`CONSTRAINT_STATE` — `FORCE_ENABLE` may fail if the source data contains duplicate key values. Only real **data**
tables are migrated (`MergeTree` family, `Memory`, `Log`, …); **views** (`View`/`MaterializedView`) are emitted as a
commented review section (`GENERATE_VIEWS`); **integration/virtual-engine** tables (`Distributed`, `Dictionary`,
`Kafka`, `S3Queue`, `Set`, `Join`, `MySQL`, `PostgreSQL`, `MongoDB`, …) are skipped with a note, as are `ALIAS` /
`EPHEMERAL` columns (not stored in ClickHouse). Because ClickHouse identifiers are **case-sensitive**,
`IDENTIFIER_CASE_INSENSITIVE=true` (the recommended default) folds them to upper case so Exasol queries need no quotes;
use `false` if a table has names differing only by case (e.g. `Val` and `val`), which would otherwise collide.

**Why some columns are read with a function on the source.** Verified live with the ClickHouse JDBC driver: the driver
cannot transfer some types directly (it reports them as JDBC type `OTHER`), so the generated IMPORT reads them as text
via **`toString(..)`** — `UUID`, `Array`, `Tuple`, `Map`, `Nested`, `IPv4`, `IPv6`, `JSON`, `Variant`, `Dynamic`, the
geo types, and `SimpleAggregateFunction`; huge integers and `Decimal(P>36)` under `DECIMAL_OVERFLOW='VARCHAR'` are also
read via `toString(..)` for lossless text. Two conversions are forced by Exasol's data model and are handled instead of
failing silently: Exasol stores an empty string as `NULL` (so a ClickHouse `String` `''` becomes `NULL`), and Exasol
has no floating-point `inf`/`nan` (so a ClickHouse Float `inf`/`-inf`/`nan` becomes `NULL`, read via
`if(isFinite(..))`); accordingly `NOT NULL` is emitted only on exact numeric/temporal/boolean columns, never on
character or Float columns. Everything else (integers, fitting `Decimal`, `String`/`FixedString`, `Date`/`Date32`,
`DateTime`, `DateTime64` with full sub-seconds, `Bool`, `Enum` → its label) transfers directly.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"` table of
standardized, cross-database-comparable metrics (row count, per-column NULL counts, exact integer/fixed-decimal
MIN/MAX/SUM — never Float, huge integers or `Decimal(>36)`, date/timestamp MIN/MAX to the second, DISTINCT counts)
computed on **both** ClickHouse and Exasol, plus a `DATABASE_MIGRATION."<schema>_MIG_CHK"` summary flagging each metric
**`OK` / `DEVIATION`**. It is written to be tolerant of the unavoidable ClickHouse↔Exasol differences: an empty string
and `inf`/`nan` are counted as `NULL` on the ClickHouse side, integer `SUM` is computed over `Decimal` (so ClickHouse's
own wrap-around does not cause a false deviation), and aggregates over an empty table use the `-OrNull` combinator to
match Exasol's `NULL`. Review with `SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only the
objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [clickhouse_to_exasol.sql](clickhouse_to_exasol.sql) for more information!


### CSV

The method of importing a CSV file depends on the location of the file.
- Import a file stored on your **local machine** via EXAplus:
```sql
IMPORT INTO <table> FROM LOCAL CSV FILE '<filename>' <options>;
```
Example:
``` sql
IMPORT INTO MY_SCHEMA.MY_TABLE
FROM LOCAL CSV FILE 'C:\Users\my_user\Downloads\data.csv'
COLUMN SEPARATOR = ',' 
COLUMN DELIMITER = '"' 
ROW SEPARATOR = 'CRLF' -- CR when file was generated on a unix systems, CRLF when created on windows
SKIP = 1 -- skip the header
;
```

- Import from **HDFS**: See [Hadoop ETL UDFs](https://github.com/EXASOL/hadoop-etl-udfs/blob/main/README.md)

- Import from **S3**: See [Load Data from Amazon S3 Using IMPORT](https://docs.exasol.com/db/latest/loading_data/load_data_amazon_s3.htm) for single file import, for importing multiple files scroll down to [S3](#s3)

For more details on `IMPORT` see [IMPORT](https://docs.exasol.com/db/latest/sql/import.htm). For further help on typical CSV-formatting issues, see

* [How to load bad CSV files](https://exasol.my.site.com/s/article/How-to-load-bad-CSV-files?language=en_US)
* [Proper csv export from MySQL](https://exasol.my.site.com/s/article/Proper-csv-export-from-MySQL?language=en_US)
* [Proper csv export from IBM DB2](https://exasol.my.site.com/s/article/Proper-csv-export-from-IBM-DB2?language=en_US)
* [Proper csv export from Oracle](https://exasol.my.site.com/s/article/Proper-csv-export-from-Oracle?language=en_US)
* [Proper csv export from PostgreSQL](https://exasol.my.site.com/s/article/Proper-csv-export-from-PostgreSQL?language=en_US)
* [Proper csv export from Microsoft SQL Server](https://exasol.my.site.com/s/article/Proper-csv-export-from-Microsoft-SQL-Server?language=en_US)


### Db2

The [db2_to_exasol.sql](db2_to_exasol.sql) script generates the statements to migrate an **IBM Db2 for
Linux/Unix/Windows** database (Db2 11.x / 12.x) to Exasol v8. It runs on the **target** Exasol database, reads the
**source** metadata through a JDBC connection (the native `SYSCAT` catalog) and **returns** the statements to
recreate and load the source. It changes nothing itself — you review the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [db2_to_exasol.sql](db2_to_exasol.sql) once; it creates
  `DATABASE_MIGRATION.DB2_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the IBM Data Server Driver for JDBC and SQLJ (**`jcc`**)
  ([Maven](https://mvnrepository.com/artifact/com.ibm.db2/jcc)). See
  [Load data from Db2](https://docs.exasol.com/db/latest/loading_data/connect_sources/db2.htm).
* **Create a connection** on the target pointing at the source database. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the CONSTRAINT
  STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.DB2_TO_EXASOL(
    'DB2_JDBC',         -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    '%',                -- SCHEMA_FILTER: source schema(s): 'DB2INST1', 'APP_%', '%' (all; system schemas always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'MY_TABLE', 'MY_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate Db2 comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    true,               -- GENERATE_PARTITION_BY: true => best-effort PARTITION BY from a single-column Db2 range key; complex partitioning is listed as a commented review note; false => skip
    true,               -- GENERATE_DISTRIBUTION_BY: true (default) => add DISTRIBUTE BY from the Db2 DISTRIBUTE BY HASH key; false => skip
    'HEX',              -- BINARY_HANDLING: 'HEX' (recommended; binary/blob migrated losslessly as hex text - Db2 has no base64) or 'SKIP' (load NULL)
    'VARCHAR',          -- DECFLOAT_HANDLING: 'VARCHAR' (recommended; lossless text, keeps all 16/34 digits) or 'DOUBLE' (~15-16 significant digits)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build per-table "<table>_MIG_CHK" metric tables and a "<schema>_MIG_CHK" summary that compares source vs. target (run after the IMPORTs)
);
```

This script generates, in this order: `CREATE SCHEMA` / `CREATE TABLE` (every type mapped, plus `NOT NULL`,
`DEFAULT`s and the `PRIMARY KEY`, created disabled); `FOREIGN KEY`s (disabled, composite supported); a best-effort
`PARTITION BY` / `DISTRIBUTE BY`; table & column `COMMENT`s; the `IMPORT`s; a **CONSTRAINT STATE** section to run
after the load; the source views as a **commented** review section; and (with `CHECK_MIGRATION`) a **DATA
VALIDATION** section.

**Data types & limitations.** Every Db2 type is covered (no silent drops). `SMALLINT`/`INTEGER`/`BIGINT` →
`DECIMAL(5/10/19,0)`; `DECIMAL`/`NUMERIC(p,s)` → `DECIMAL(p,s)`; **`DECFLOAT`** → `VARCHAR` (lossless, keeps all
16/34 digits) or `DOUBLE` (`DECFLOAT_HANDLING`); `REAL`/`DOUBLE` → `DOUBLE`. `DATE` → `DATE`; **`TIME`** →
`VARCHAR(8)` (`HH:MM:SS`); **`TIMESTAMP(p)`** → `TIMESTAMP(min(p,9))` (Exasol's maximum precision is 9). Character:
`CHAR`/`VARCHAR` → `CHAR`/`VARCHAR` `UTF8` (char > 2000 → VARCHAR); `CLOB`/`LONG VARCHAR` → `VARCHAR(2000000)`;
**`GRAPHIC`/`VARGRAPHIC`/`DBCLOB`** (double-byte) → `CHAR`/`VARCHAR` `UTF8`. **Binary** (`CHAR`/`VARCHAR FOR BIT
DATA`, `BINARY`, `VARBINARY`, `BLOB`, `ROWID`) → **hex text** (`BINARY_HANDLING`; Db2 has no base64). `XML` →
`VARCHAR` (via `XMLSERIALIZE`); `BOOLEAN` → `BOOLEAN`. **DISTINCT-type UDTs** are resolved via `SYSCAT.DATATYPES`
to their source built-in and migrated as that base type. The IMPORT **fails loudly rather than corrupting data**
when a value exceeds 2,000,000 characters (unless `TRUNCATE_LONG_STRINGS=true`). **Db2 binary > 16,336 bytes**
hits Db2's `HEX` limit (FOR BIT DATA fails loudly; BLOB is truncated — use `BINARY_HANDLING='SKIP'` to avoid
partial data). **Always excluded** (so only real user data appears): the Db2 system schemas (`SYS*`, `NULLID`).
Not migrated (out of scope): indexes, `UNIQUE`/`CHECK` constraints, triggers, routines, sequences, MQTs.
`IDENTITY` and `GENERATED` columns are migrated as plain columns carrying their values.

**Why some columns are read with a function/cast on the source.** Verified live with jcc 12.1.5.0: the driver
cannot transfer `DECFLOAT`, `GRAPHIC`/`VARGRAPHIC`/`DBCLOB`, `BLOB` or DISTINCT-UDT values directly ("unknown JDBC
type"), so they are read via `CAST(.. AS VARCHAR/base)` and `HEX(..)`; `TIME` is read via `REPLACE(CHAR(..),
'.',':')` → `HH:MM:SS`; `XML` via `XMLSERIALIZE`; column aliases are ignored by the driver, so every metadata
IMPORT carries an explicit derived column list.

**Partitioning & distribution.** A single-column Db2 **range-partition** key is mapped to an Exasol `PARTITION
BY` (`GENERATE_PARTITION_BY`), and the Db2 **`DISTRIBUTE BY HASH`** key to an Exasol `DISTRIBUTE BY`
(`GENERATE_DISTRIBUTION_BY`, default true) — both verified live. Complex / multi-column / expression
partitioning is emitted as a commented manual-review note.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table of standardized, cross-database-comparable metrics (row count, per-column NULL counts, numeric MIN/MAX/SUM,
date/timestamp MIN/MAX) computed on **both** Db2 and Exasol, plus a `DATABASE_MIGRATION."<schema>_MIG_CHK"`
summary flagging each metric **`OK` / `DEVIATION`**. Review with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only
the objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [db2_to_exasol.sql](db2_to_exasol.sql) for more information!


### Exasol

The [exasol_to_exasol.sql](exasol_to_exasol.sql) script generates the statements to migrate one Exasol
database to another. It runs on the **target**, reads the **source** metadata through a connection (EXA or
JDBC) and **returns** the statements to recreate and load the source. It changes nothing itself — you review
the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [exasol_to_exasol.sql](exasol_to_exasol.sql) once;
  it creates `DATABASE_MIGRATION.EXASOL_TO_EXASOL`).
* **Create a connection** on the target pointing at the **source** Exasol database. Both the native **EXA**
  and the **JDBC** interface are built into Exasol — no driver to install (unlike every other source).
  **Prefer EXA**: `IMPORT FROM EXA` is always parallelized, so loading directly from another Exasol database
  is significantly faster. For self-signed certificates add the certificate fingerprint or `nocertcheck` and
  list all source nodes. Ready-to-edit `CREATE CONNECTION` examples and a connection test are at the bottom
  of the script (a self-managed Exasol — on-prem or in any cloud, e.g. AWS/GCP/Azure — and Exasol SaaS, which
  uses a slightly different connection string).
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it (a few seconds, depending on the
  number of tables).
* **Copy the result set** into another session and execute the statements **in the output order**.

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.EXASOL_TO_EXASOL(
   'EXASOL_EXA'  -- CONNECTION_NAME: the connection to the SOURCE database
  ,'EXA'         -- CONNECTION_SETTING: 'EXA' (native, parallel, faster) or 'JDBC'
  ,false         -- IDENTIFIER_CASE_INSENSITIVE: false = verbatim/quoted, recommended (preserves lower/MixedCase); true = fold ALL identifiers to UPPER
  ,'%TPCDS_1GB%' -- SCHEMA_FILTER: schema name/filter, '%' = all (SYS, EXA_STATISTICS and virtual schemas are always excluded)
  ,'%'           -- TABLE_FILTER: table name/filter, '%' = all
  ,true          -- GENERATE_VIEWS: true/false, include views (emitted as CREATE OR REPLACE FORCE VIEW)
  ,'%'           -- VIEW_FILTER: view name/filter, '%' = all
  ,'FORCE_DISABLE' -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' (each key ends in its source ENABLED/DISABLED state) or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
  ,'8'           -- TARGET_VERSION: '8' (default) or '7' (downgrade: TIMESTAMP(p) -> TIMESTAMP)
);
```

This script generates, in this order:
* `CREATE SCHEMA` and `CREATE TABLE` — columns keep their **exact source type** (so every data type *and* its
  character set `ASCII`/`UTF8` is reproduced 1:1), plus `NOT NULL`, `IDENTITY` and column `DEFAULT`s; primary
  keys are created **disabled** (in constraint order)
* `ALTER TABLE … ADD … FOREIGN KEY` (created **disabled**)
* `ALTER TABLE … PARTITION BY` and `ALTER TABLE … DISTRIBUTE BY`
* table & column `COMMENT`s
* `IMPORT` of the data (typed transfer — differing source/target NLS does not affect the data; nanosecond
  `TIMESTAMP(9)` is preserved over both EXA and JDBC)
* a **CONSTRAINT STATE** section to run after the import (primary/foreign keys are always created disabled so
  loading is much faster and order-independent; this section sets each key's final state per `CONSTRAINT_STATE`
  — `FORCE_DISABLE` keeps them disabled, `SET_AS_SOURCE` restores the source state, `FORCE_ENABLE` enables every
  key — primary keys before foreign keys)
* views, including their comment, created `WITH FORCE`

System schemas (`SYS`, `EXA_STATISTICS`) and **virtual** objects are skipped. `7.1 → 8` and `7.1 → 7.1`
work out of the box; for a downgrade `8 → 7.1` set `TARGET_VERSION='7'`. Not migrated (out of scope):
functions, scripts/UDFs/adapters, users/roles/privileges, connections.

**Privileges/visibility:** the source metadata is read from the `EXA_ALL_*` system views **through the
connection's user**, so the script sees — and generates statements for — only the objects that user may
access on the source; the generated statements run on the target only where you have the matching
privileges. **To migrate everything, use a user with DBA privileges on both the source and the target.**

See the header of [exasol_to_exasol.sql](exasol_to_exasol.sql) for more information!


### Google BigQuery

In order to connect Exasol to Google BigQuery you need to carry out the steps outlined in [Connecting Google BigQuery to Exasol](https://docs.exasol.com/loading_data/connect_databases/google_bigquery.htm). 

Now, test the connectivity with a simple query:

```sql
SELECT *
FROM   (
               IMPORT FROM JDBC AT <name_of_connection>
			   STATEMENT 'SELECT  1'
	   );
```

For the actual data-migration, see script [bigquery_to_exasol.sql](bigquery_to_exasol.sql)

Note: Due to the lack of an alternative datatype, the following Google BigQuery datatypes; `DATE`,`DATETIME`,`TIMESTAMP` and `ARRAY` are stored as VARCHAR. 


### MariaDB

The [mariadb_to_exasol.sql](mariadb_to_exasol.sql) script generates the statements to migrate a MariaDB database
(**MariaDB 10.5+ / 11.x / 12.x**) to Exasol v8. It runs on the **target** Exasol database, reads the **source**
metadata through a JDBC connection and **returns** the statements to recreate and load the source. It changes
nothing itself — you review the output and run it, in the order returned. *(MariaDB is a fork of MySQL; this
script shares most of the `mysql_to_exasol.sql` mapping but handles the MariaDB-specific behavior below.)*

**Step by step**
* **Install** the script on the **target** database (run [mariadb_to_exasol.sql](mariadb_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.MARIADB_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the latest MariaDB **`mariadb-java-client`** driver
  ([Maven](https://mvnrepository.com/artifact/org.mariadb.jdbc/mariadb-java-client)). See
  [Load data from MariaDB](https://docs.exasol.com/db/latest/loading_data/connect_sources/mariadb.htm).
* **Create a connection** on the target pointing at the source database. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the
  CONSTRAINT STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.MARIADB_TO_EXASOL(
    'MARIADB_JDBC',     -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    '%',                -- SCHEMA_FILTER: source database(s): 'mydb', 'sales_%', '%' (all; system schemas always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'my_table', 'my_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate MariaDB comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    true,               -- GENERATE_PARTITION_BY: true => add a best-effort PARTITION BY from a single-column MariaDB partition key; complex partitioning is listed as a commented manual-review note; false => skip
    'BASE64',           -- BINARY_HANDLING: 'BASE64' (recommended; binary/blob migrated losslessly as base64 text - Exasol has no general binary type) or 'SKIP' (load NULL)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; decimal>36 -> DECIMAL(36,s); IMPORT fails for values needing > 36 digits), 'DOUBLE' (~15 significant digits) or 'VARCHAR' (lossless text)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    'NULL',             -- TEMPORAL_OUT_OF_RANGE: 'NULL' (recommended for MariaDB; zero-date -> NULL, matching the driver), 'CLAMP' (-> 0001-01-01) or 'FAIL' (IMPORT fails loudly on a zero-date)
    false,              -- TINYINT1_AS_BOOLEAN: false (recommended; tinyint(1) -> DECIMAL(3,0), value preserved) or true (tinyint(1) -> BOOLEAN)
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build per-table "<table>_MIG_CHK" metric tables and a "<schema>_MIG_CHK" summary that compares source vs. target (run after the IMPORTs)
);
```

This script generates, in this order: `CREATE SCHEMA` / `CREATE TABLE` (every type mapped, plus `NOT NULL`,
`DEFAULT`s and the `PRIMARY KEY`, created disabled); `FOREIGN KEY`s (disabled, composite supported); a
best-effort `PARTITION BY`; table & column `COMMENT`s; the `IMPORT`s; a **CONSTRAINT STATE** section to run after
the load; the source views as a **commented** review section; and (with `CHECK_MIGRATION`) a **DATA VALIDATION**
section.

**Data types & limitations.** Every MariaDB type is covered (no silent drops). Integers map to
`DECIMAL(3/5/7/10/19,0)` — **`UNSIGNED` widens** `mediumint`→`DECIMAL(8,0)` and `bigint`→`DECIMAL(20,0)`;
`decimal(p,s)`→`DECIMAL(p,s)`, `float`/`double`→`DOUBLE`, `bit(M)`→`DECIMAL`. `date`→`DATE`; `datetime(p)` keeps
full precision; **`timestamp(p)`→`TIMESTAMP(p) WITH LOCAL TIME ZONE`**, `datetime(p)`→`TIMESTAMP(p)` (wall clock).
Character columns map to **`UTF8`**; `char>2000`→`VARCHAR`; `tinytext…longtext`/`json`→`VARCHAR(2000000)`
(**MariaDB `JSON` is an alias for `LONGTEXT`**); **`enum`/`set`→`VARCHAR`**. **MariaDB-only native types**:
**`UUID`→`CHAR(36)`**, **`INET4`→`VARCHAR(15)`**, **`INET6`→`VARCHAR(45)`**. **`binary`/`varbinary`/`*blob`→
base64 text** (`BINARY_HANDLING`). `time`→`VARCHAR(17)` (Exasol has no TIME type; MariaDB `TIME` spans
`-838:59:59 … 838:59:59`), `year`→`VARCHAR(4)`, spatial types→**`GEOMETRY`** (WKT). **`tinyint(1)`**→`DECIMAL(3,0)`
(value preserved; the driver otherwise coerces it to boolean), or `BOOLEAN` with `TINYINT1_AS_BOOLEAN=true`.
**`decimal` with > 36 digits** is handled via `DECIMAL_OVERFLOW`. The IMPORT **fails loudly rather than
corrupting data** when a value needs more than 36 decimal digits (`CAP`) or exceeds 2,000,000 characters (unless
`TRUNCATE_LONG_STRINGS=true`). **Always excluded** (so only real user data appears): the MariaDB **system
schemas** (`mysql`, `information_schema`, `performance_schema`, `sys`) and **sequences**. Not migrated (out of
scope): indexes, `UNIQUE`/`CHECK` constraints, triggers, routines, events. `AUTO_INCREMENT` and `STORED`/`VIRTUAL`
generated columns are migrated as plain columns carrying their values.

**Defaults & casts (MariaDB specifics).** MariaDB's `information_schema` returns SQL-literal-formatted defaults
(a no-default column reads as `'NULL'`, string defaults are already quoted, `CURRENT_TIMESTAMP` reads as
`current_timestamp()`); they are passed through faithfully. Some columns must be read with a `CAST` on the source
(verified with Connector/J 3.5.9): `UNSIGNED` integers and `BIT` exceed their signed Java type (and overflow on a
direct read), `YEAR` is returned as a `DATE`, `TIME` keeps its range/fraction, and the native `UUID` type is not
transferable directly — all are read via `CAST(.. AS CHAR)` into the target.

**Zero-dates.** MariaDB allows `0000-00-00` and the MariaDB driver converts it to `NULL` on read, so the default
`TEMPORAL_OUT_OF_RANGE='NULL'` loads such values as `NULL`; `CLAMP` maps them to `0001-01-01` and `FAIL` makes the
IMPORT fail loudly.

**Sequences & system-versioned tables.** `CREATE SEQUENCE` objects are **skipped** (Exasol has no sequence type).
**System-versioned** tables (`WITH SYSTEM VERSIONING`) are migrated as a normal table holding their **current**
rows (Exasol has no system-versioning; the hidden period columns are not migrated and are dropped from the PK).

**Partitioning.** A single-column MariaDB partition key is mapped best-effort to an Exasol `PARTITION BY`;
`HASH`/`KEY`/expression partitioning is emitted as a commented review note. A MariaDB partitioned table is one
logical table, so data is never migrated twice. (MariaDB has no distribution concept, so no `DISTRIBUTE BY`.)

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table of standardized, cross-database-comparable metrics computed on **both** MariaDB and Exasol, plus a
`DATABASE_MIGRATION."<schema>_MIG_CHK"` summary flagging each metric **`OK` / `DEVIATION`**. Review with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only
the objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [mariadb_to_exasol.sql](mariadb_to_exasol.sql) for more information!


### MySQL

The [mysql_to_exasol.sql](mysql_to_exasol.sql) script generates the statements to migrate a MySQL
database (**MySQL 8 / 9**, backward compatible with earlier 5.x) to Exasol v8. It runs on the **target** Exasol
database, reads the **source** metadata through a JDBC connection and **returns** the statements to recreate and
load the source. It changes nothing itself — you review the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [mysql_to_exasol.sql](mysql_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.MYSQL_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the latest MySQL **`mysql-connector-j`** driver
  ([Maven](https://mvnrepository.com/artifact/com.mysql/mysql-connector-j)). See
  [Load data from MySQL](https://docs.exasol.com/db/latest/loading_data/connect_sources/mysql.htm).
* **Create a connection** on the target pointing at the source database. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it (a few seconds, depending on the number
  of tables).
* **Copy the result set** into another session and execute the statements **in the output order** (the
  CONSTRAINT STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.MYSQL_TO_EXASOL(
    'MYSQL_JDBC',       -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    '%',                -- SCHEMA_FILTER: source database(s): 'mydb', 'sales_%', '%' (all; system schemas always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'my_table', 'my_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate MySQL comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    true,               -- GENERATE_PARTITION_BY: true => add a best-effort PARTITION BY from a single-column MySQL partition key; complex partitioning is listed as a commented manual-review note; false => skip
    'BASE64',           -- BINARY_HANDLING: 'BASE64' (recommended; binary/blob migrated losslessly as base64 text - Exasol has no general binary type) or 'SKIP' (load NULL)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; decimal>36 -> DECIMAL(36,s); IMPORT fails for values needing > 36 digits), 'DOUBLE' (~15 significant digits) or 'VARCHAR' (lossless text)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    'FAIL',             -- TEMPORAL_OUT_OF_RANGE: 'FAIL' (recommended; IMPORT fails on a zero-date / out-of-range date), 'NULL' (load NULL) or 'CLAMP' (clamp to the Exasol min)
    false,              -- TINYINT1_AS_BOOLEAN: false (recommended; tinyint(1) -> DECIMAL(3,0), value preserved) or true (tinyint(1) -> BOOLEAN)
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build per-table "<table>_MIG_CHK" metric tables and a "<schema>_MIG_CHK" summary that compares source vs. target (run after the IMPORTs)
);
```

This script generates, in this order:
* `CREATE SCHEMA` and `CREATE TABLE` — every data type mapped to a sensible Exasol type, plus `NOT NULL`,
  column `DEFAULT`s and the `PRIMARY KEY` (created disabled)
* `ALTER TABLE … ADD … FOREIGN KEY` (created disabled; composite keys supported; keys to tables outside the
  migration scope are skipped)
* with `GENERATE_PARTITION_BY`: `ALTER TABLE … PARTITION BY` from a single-column MySQL partition key (best-effort)
* table & column `COMMENT`s (with `GENERATE_COMMENTS`)
* `IMPORT` of the data (typed transfer — differing source/target NLS does not affect the data)
* a **CONSTRAINT STATE** section to run after the IMPORTs (keys created disabled for a fast, order-independent
  load; this section then sets them per `CONSTRAINT_STATE`)
* with `GENERATE_VIEWS`: the source views as a **commented** manual-review section (MySQL SQL is not
  auto-translated)
* with `CHECK_MIGRATION`: a **DATA VALIDATION** section (see below)

**Data types & limitations.** Every MySQL type is covered (no silent drops). Integers map to
`DECIMAL(3/5/7/10/19,0)` — **`UNSIGNED` widens** `mediumint`→`DECIMAL(8,0)` and `bigint`→`DECIMAL(20,0)`;
`decimal(p,s)`→`DECIMAL(p,s)`, `float`/`double`→`DOUBLE`, `bit(M)`→`DECIMAL`. `date`→`DATE`; `datetime(p)` keeps
full precision; **`timestamp(p)`→`TIMESTAMP(p) WITH LOCAL TIME ZONE`** (the tz-aware instant type), `datetime(p)`→
`TIMESTAMP(p)` (wall clock). Character columns map to **`UTF8`**; `char>2000`→`VARCHAR`; `tinytext…longtext`/
`json`→`VARCHAR(2000000)`; **`enum`/`set`→`VARCHAR`** (label / CSV). **`binary`/`varbinary`/`*blob`→base64 text**
(`BINARY_HANDLING`, lossless, decode downstream). `time`→`VARCHAR(17)` (Exasol has no TIME type; MySQL `TIME`
spans `-838:59:59 … 838:59:59` and keeps fractional seconds); `year`→`VARCHAR(4)`; spatial types→**`GEOMETRY`**
(WKT via `ST_AsText`). **`tinyint(1)`** → `DECIMAL(3,0)` (value preserved; the JDBC driver otherwise coerces it
to boolean, collapsing any non‑0/1 to 1), or `BOOLEAN` with `TINYINT1_AS_BOOLEAN=true`. **`decimal` with > 36
digits** is handled via `DECIMAL_OVERFLOW` (`CAP` / `DOUBLE` / `VARCHAR`). The IMPORT **fails loudly rather than
corrupting data** when a value needs more than 36 decimal digits (`CAP`), exceeds 2,000,000 characters (unless
`TRUNCATE_LONG_STRINGS=true`), or is a zero-date / out-of-range date (`TEMPORAL_OUT_OF_RANGE='FAIL'`; `NULL` or
`CLAMP` are available — see the optional `zeroDateTimeBehavior` driver note at the bottom of the script).
**Always excluded** (so only real user data appears): the MySQL **system schemas** (`mysql`,
`information_schema`, `performance_schema`, `sys`). Not migrated (out of scope): indexes, `UNIQUE`/`CHECK`
constraints, triggers, routines, events, users/grants. `AUTO_INCREMENT` columns and `STORED`/`VIRTUAL` generated
columns are migrated as plain columns carrying their values (Exasol has no auto-increment / computed columns).

**Why some columns are read with a `CAST` on the source.** Verified live with Connector/J 9.7: `UNSIGNED`
integers exceed their signed Java type (e.g. `SMALLINT UNSIGNED` 60000 overflows `java.lang.Short`;
`BIGINT UNSIGNED` / `BIT(64)` overflow `java.lang.Long`), so every unsigned integer / bit is transferred as text
into a `DECIMAL` target; `YEAR` is returned as a `DATE` by the driver, so it is read with `CAST(.. AS CHAR)`;
`TIME` likewise, to keep its full range and fractional seconds.

**Partitioning.** A single-column MySQL partition key (e.g. `RANGE COLUMNS(sale_date)`) is mapped best-effort to
an Exasol `PARTITION BY` on that column; `HASH`/`KEY`/expression partitioning is emitted as a commented
manual-review note. A MySQL partitioned table is one logical table, so data is never migrated twice. (MySQL has
no distribution/clustering-key concept, so no `DISTRIBUTE BY` is generated.)

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table holding standardized, cross-database-comparable metrics (row count, per-column NULL counts, distinct
counts, numeric MIN/MAX/SUM, character length MIN/MAX) computed on **both** MySQL and Exasol, plus a
`DATABASE_MIGRATION."<schema>_MIG_CHK"` summary that lists every metric side by side with an **`OK` / `DEVIATION`**
status. Review deviations with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees —
and generates statements for — only the objects that user may access. **To migrate everything, use a user with
sufficient privileges on the source.**

See the header of [mysql_to_exasol.sql](mysql_to_exasol.sql) for more information!


### Netezza

The [netezza_to_exasol.sql](netezza_to_exasol.sql) script generates the statements to migrate an **IBM Netezza
Performance Server (NPS)** database (7.x / 11.x) to Exasol v8. It runs on the **target** Exasol database, reads the
**source** metadata through a JDBC connection (the native `_V_*` catalog) and **returns** the statements to
recreate and load the source. It changes nothing itself — you review the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [netezza_to_exasol.sql](netezza_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.NETEZZA_TO_EXASOL`).
* **Install the Netezza JDBC driver in BucketFS** — **this is required before the connection can be created.** The
  driver is **not on Maven and not publicly downloadable**, so it must be obtained from IBM and uploaded together
  with a `settings.cfg`:
    1. **Download `nzjdbc3.jar` from IBM Fix Central** (a free IBM registration is required): search for
       **"IBM Cloud Pak for Data System"**, select release **`NPS_11.3`**, and download
       ([direct link](https://www.ibm.com/support/fixcentral/swg/selectFixes?parent=ibm%7EWebSphere&product=ibm/WebSphere/IBM+Cloud+Private+for+Data+System&release=NPS_11.3&platform=All&function=all)).
       IBM help: [installing client tools](https://www.ibm.com/docs/en/netezza?topic=dls-installing-uninstalling-client-tools-software-2)
       · [client software packages](https://www.ibm.com/docs/en/netezza?topic=iucts-client-software-packages#c_datacon_client_sw_packages).
    2. **Create a plain-text `settings.cfg`** with exactly this content:
       ```
       DRIVERNAME=NETEZZA
       DRIVERMAIN=org.netezza.Driver
       PREFIX=jdbc:netezza:
       NOSECURITY=YES
       FETCHSIZE=100000
       INSERTSIZE=-1
       ```
    3. **Upload both `nzjdbc3.jar` and `settings.cfg` to BucketFS** (Exasol "add a JDBC driver":
       [on-premise guide](https://docs.exasol.com/db/latest/administration/on-premise/manage_drivers/add_jdbc_driver.htm)
       · [SaaS guide](https://docs.exasol.com/db/latest/administration/manage_drivers/add_jdbc_driver.htm)).
       On-premise example (set `WRITE_PW` and `DATABASE_NODE_IP` to your values):
       ```bash
       curl -k -X PUT -T settings.cfg https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/netezza/settings.cfg
       curl -k -X PUT -T nzjdbc3.jar  https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/netezza/nzjdbc3.jar
       ```
* **Create a connection** on the target. **IMPORTANT:** point it at the **source database to migrate** (e.g.
  `jdbc:netezza://host:5480/MYDB`), **not** at the `SYSTEM` database — Netezza cannot hold user tables in `SYSTEM`
  and its `_V_*` catalog views are database-scoped. A ready-to-edit `CREATE CONNECTION` example and a connection
  test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the CONSTRAINT
  STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.NETEZZA_TO_EXASOL(
    'NETEZZA_JDBC',     -- CONNECTION_NAME: JDBC connection (pointing at the SOURCE database, not SYSTEM)
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    '%',                -- SCHEMA_FILTER: source schema(s): 'MYSCHEMA', 'APP_%', '%' (all; system schemas always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'MY_TABLE', 'MY_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate Netezza comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    true,               -- GENERATE_DISTRIBUTION_BY: true (default) => add DISTRIBUTE BY from the Netezza hash distribution key; false => skip
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; numeric>36 -> DECIMAL(36,s); IMPORT fails for values needing > 36 digits), 'DOUBLE' (~15 digits) or 'VARCHAR' (lossless text)
    'VARCHAR',          -- INTERVAL_HANDLING: 'VARCHAR' (recommended; interval as lossless text) or 'INTERVAL' (native Exasol INTERVAL, best-effort - day-time intervals only)
    'HEX',              -- BINARY_HANDLING: 'HEX' (recommended; BINARY/VARBINARY migrated losslessly as hex text via to_hex - max 32000 bytes) or 'SKIP' (load NULL)
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build "<table>_MIG_CHK" metric tables + a "<schema>_MIG_CHK" summary (source vs target) for post-load validation
);
```

This script generates, in this order: `CREATE SCHEMA` / `CREATE TABLE` (every type mapped, plus `NOT NULL`,
`DEFAULT`s and the `PRIMARY KEY`, created disabled); `FOREIGN KEY`s (disabled, composite supported); a
`DISTRIBUTE BY` from the Netezza distribution key; table & column `COMMENT`s; the `IMPORT`s; a **CONSTRAINT STATE**
section to run after the load; the source views as a **commented** review section; and (with `CHECK_MIGRATION`) a
**DATA VALIDATION** section.

**Data types & limitations.** *Every* type this NPS supports was CREATE-probed live; all are covered (no silent
drops). `BYTEINT`/`SMALLINT`/`INTEGER`/`BIGINT` → `DECIMAL(3/5/10/19,0)`; `NUMERIC(p,s)` → `DECIMAL(p,s)` (Netezza
max precision 38; `p > 36` → `DECIMAL_OVERFLOW`); `REAL`/`DOUBLE PRECISION`/`FLOAT` → `DOUBLE`. `CHARACTER`/
`CHARACTER VARYING` and the national `NCHAR`/`NVARCHAR` → `CHAR`/`VARCHAR` `UTF8` (char > 2000 → `VARCHAR`). `DATE`
→ `DATE`; **`TIME`** → `VARCHAR(15)`, **`TIME WITH TIME ZONE`** → `VARCHAR(21)` (Exasol has no `TIME` type);
**`TIMESTAMP`** → `TIMESTAMP(6)` (full microsecond precision). **`INTERVAL`** → `VARCHAR` (lossless) or a best-effort
native Exasol `INTERVAL DAY TO SECOND` (`INTERVAL_HANDLING`). `BOOLEAN` → `BOOLEAN`. **`JSON`/`JSONB`/`JSONPATH`** →
`VARCHAR` (text). **`BINARY`/`VARBINARY`** (reported as `BINARY VARYING`) → `VARCHAR` **hex text** via `to_hex`
(`BINARY_HANDLING`). **`ST_GEOMETRY`** → `VARCHAR` (WKT, best-effort, via `ST_ASTEXT`). A `VARCHAR(2000000)`
catch-all covers anything unexpected (no silent drops). The IMPORT **fails loudly rather than corrupting data** when
a `NUMERIC` needs more than 36 digits under `DECIMAL_OVERFLOW='CAP'`, or a binary value exceeds 32000 bytes under
`BINARY_HANDLING='HEX'` (Netezza's 64000-char VARCHAR limit on the hex text). **Internal data types** (`ROWID`,
`CREATEXID`, `DELETEXID`, `DATASLICEID`) are pseudo-columns not present in the catalog, so they are never migrated.
**Temporal** types are stored internally as integers but read as calendar values (migrated by value, full µs).
**Always excluded** (so only real user data appears): the Netezza system schemas (`DEFINITION_SCHEMA`,
`INFORMATION_SCHEMA`). Not migrated (out of scope): indexes/zone maps, `ORGANIZE ON` (CBT) clustering, `UNIQUE`/
`CHECK` constraints, sequences, procedures, materialized views. **Not present in this NPS** (CREATE rejects them, so
they cannot occur): `MONEY`, `GRAPHIC`/`VARGRAPHIC`, `LONG VARCHAR`, `CLOB`/`BLOB`, `BYTE`/`VARBYTE`, `TIMESTAMP
WITH TIME ZONE`, `XML`, `ARRAY`, `UUID`.

**Why some columns are read with a cast/function on the source.** Verified live with the Netezza JDBC driver
(`nzjdbc3.jar`, NPS 11.3.1.2): the driver cannot transfer some types directly, so the generated IMPORT reads them as
text — `TIME` (`Bad value for NZ_TIME`) and `INTERVAL` (`unknown` JDBC type) and `TIME WITH TIME ZONE` via
`CAST(.. AS VARCHAR)`; **`BINARY`/`VARBINARY`** (raw = "unknown") via **`to_hex(..)`**; **`ST_GEOMETRY`** (raw + cast
both fail) via **`ST_ASTEXT(..)`** (WKT). Everything else — integers, `NUMERIC`, `REAL`/`DOUBLE`, all char types
(incl. multibyte `NCHAR`/`NVARCHAR`), `DATE`, `TIMESTAMP` (full µs), `BOOLEAN`, and **`JSON`/`JSONB`/`JSONPATH`**
(raw transfer works) — is read directly. Column `DEFAULT`s carry a Netezza `::"TYPE"` cast (e.g. `'NEW'::"NVARCHAR"`)
which is stripped. (The driver honours column aliases; explicit derived column lists are emitted anyway for
robustness, as in the other reworks.)

**Distribution.** The Netezza hash distribution key (`DISTRIBUTE ON`) is mapped to an Exasol `DISTRIBUTE BY`
(`GENERATE_DISTRIBUTION_BY`, default true), verified live. Netezza has **no range partitioning** (only hash
distribution + `ORGANIZE ON` clustering), so there is no `GENERATE_PARTITION_BY`; `ORGANIZE ON` is not mapped.

**Intervals.** `INTERVAL_HANDLING='VARCHAR'` (default) migrates the interval as lossless text
(`1 year 2 mons 3 days`). `INTERVAL_HANDLING='INTERVAL'` builds a native Exasol `INTERVAL DAY TO SECOND` from the
day-time components (via Netezza `EXTRACT`) — a best-effort that covers **day-time** intervals; year/month
components and sub-second fractions are not representable in Exasol's `INTERVAL DAY TO SECOND` and are not carried,
so use `VARCHAR` when those occur.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table of standardized, cross-database-comparable metrics (row count, per-column NULL counts, numeric MIN/MAX/SUM,
date/timestamp MIN/MAX, variable-char min/max length) computed on **both** Netezza and Exasol, plus a
`DATABASE_MIGRATION."<schema>_MIG_CHK"` summary flagging each metric **`OK` / `DEVIATION`**. Review with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only
the objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [netezza_to_exasol.sql](netezza_to_exasol.sql) for more information!


### Oracle

The [oracle_to_exasol.sql](oracle_to_exasol.sql) script generates the statements to migrate an **Oracle** database
(verified on Oracle 26ai / 23.26) to Exasol v8. It runs on the **target** Exasol database, reads the **source**
metadata through an Oracle connection — either an **ORA** (OCI / Oracle Instant Client, faster, recommended) or a
**JDBC** connection; the connection type is **auto-detected** — and **returns** the statements to recreate and load
the source. It changes nothing itself — you review the output and run it, in the order returned. An Oracle schema
(owner) maps to an Exasol schema.

**Step by step**
* **Install** the script on the **target** database (run [oracle_to_exasol.sql](oracle_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.ORACLE_TO_EXASOL`).
* **Install the Oracle driver in BucketFS** — **required before the connection can be created.** Choose the
  transport (you can install both):
    1. **ORA / OCI (recommended, fastest):** the **Oracle Instant Client**. **The Instant Client version must match
       your Exasol version** — see the table in
       [Exasol's docs](https://docs.exasol.com/db/latest/administration/on-premise/manage_drivers/oracle_instant_client.htm):
       | Exasol version | Oracle Instant Client |
       |---|---|
       | ≤ 8.31.0 | 12.1.0.2.0 |
       | 8.32.0 – 2025.1.8 | 23.5.0.24.07 |
       | **2025.1.9 and higher** | **instantclient-basic-linux.x64-23.9.0.25.07.zip** |

       Upload the matching Instant Client zip to BucketFS.
    2. **JDBC (fallback, e.g. for large CLOB / INTERVAL columns):** download the latest `ojdbc11` driver from Maven
       ([com.oracle.database.jdbc:ojdbc11](https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc11)) and,
       with a `settings.cfg`, upload both to BucketFS as described in
       [Exasol's Oracle JDBC docs](https://docs.exasol.com/db/latest/loading_data/connect_sources/oracle.htm#OracleJDBC).
* **Create a connection** on the target pointing at the Oracle source (an `ORA` and/or a `JDBC` connection; the
  script auto-detects which one you pass). A ready-to-edit `CREATE CONNECTION` example and a test are at the bottom
  of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the CONSTRAINT
  STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.ORACLE_TO_EXASOL(
    'ORACLE_OCI',       -- CONNECTION_NAME: Oracle connection (ORA/OCI or JDBC - auto-detected)
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    'MYSCHEMA',         -- SCHEMA_FILTER: source schema(s)/owner(s): 'MYSCHEMA', 'APP%', 'S1, S2', '%' (all; Oracle-maintained schemas always excluded)
    '%',                -- TABLE_FILTER: table(s): 'MY_TABLE', 'MY%', 'T1, T2', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    4,                  -- PARALLEL_STATEMENTS: 1 = one IMPORT per table; N>1 = N parallel statements (partition bin-packing, else ORA_HASH(ROWID) buckets)
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate Oracle comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; NUMBER>36 -> DECIMAL(36,s), unscaled NUMBER -> DOUBLE), 'DOUBLE' (~15 digits) or 'VARCHAR' (lossless text)
    'HEX',              -- BINARY_HANDLING: 'HEX' (recommended; RAW/BLOB as hex text; BLOB capped ~2000 bytes) or 'SKIP' (load NULL)
    'VARCHAR',          -- INTERVAL_HANDLING: 'VARCHAR' (recommended; lossless text, both transports) or 'INTERVAL' (native Exasol INTERVAL - JDBC connection only)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build "<table>_MIG_CHK" metric tables + a "<schema>_MIG_CHK" summary (source vs target) for post-load validation
);
```

This script generates, in this order: an informational NLS/encoding header; `CREATE SCHEMA` / `CREATE TABLE`
(every type mapped, plus `NOT NULL`, `DEFAULT`s); `PRIMARY KEY`s and `FOREIGN KEY`s (created disabled, composite
supported); table & column `COMMENT`s; the `IMPORT`s (split into `PARALLEL_STATEMENTS` parallel statements); a
**CONSTRAINT STATE** section to run after the load; the source views as a **commented** review section; and (with
`CHECK_MIGRATION`) a **DATA VALIDATION** section.

**Data types & limitations.** *Every* Oracle 26ai type was CREATE-probed live and its transfer verified over **both**
transports. `NUMBER(p,s)` → `DECIMAL(p,s)` (`p>36` → `DECIMAL_OVERFLOW`; **negative scale** → `DECIMAL(p+|s|,0)`);
`NUMBER(p)`/`NUMBER(*,0)`/`INTEGER` → `DECIMAL(min(p,36),0)`; unscaled `NUMBER` → `DOUBLE` (or `VARCHAR`);
`FLOAT`/`BINARY_FLOAT`/`BINARY_DOUBLE` → `DOUBLE` (**`Inf`/`NaN` → `NULL`**, Exasol has neither). `CHAR`/`NCHAR` →
`CHAR` `UTF8` (>2000 → `VARCHAR`); `VARCHAR2`/`NVARCHAR2` → `VARCHAR` `UTF8`; `CLOB`/`NCLOB`/`LONG` → `VARCHAR(2000000)`.
`RAW`/`BLOB`/`LONG RAW` → `VARCHAR` **hex** (`BINARY_HANDLING`; BLOB capped ~2000 bytes/value). **`DATE`** →
**`TIMESTAMP(0)`** (Oracle `DATE` carries a time component); `TIMESTAMP(p)` → `TIMESTAMP(min(p,9))`;
`TIMESTAMP WITH TIME ZONE` → `TIMESTAMP` (**normalized to UTC**); `TIMESTAMP WITH LOCAL TIME ZONE` → `TIMESTAMP`.
`INTERVAL` → `VARCHAR` (or native Exasol `INTERVAL`, `INTERVAL_HANDLING`). `XMLTYPE`/`JSON`/`VECTOR` (23ai) →
`VARCHAR`; `SDO_GEOMETRY` → `VARCHAR` (WKT); **`BOOLEAN`** (23ai) → `BOOLEAN`. Anything else →
`VARCHAR(2000000)` catch-all (never silently dropped). The IMPORT **fails loudly rather than corrupting data** when a
`NUMBER` needs more than 36 digits under `DECIMAL_OVERFLOW='CAP'`, a char/LOB value exceeds 2,000,000 chars, or a date
is out of Exasol's `0001-01-01 .. 9999-12-31` range (e.g. a BC date). **Always excluded** (only real user data):
Oracle-maintained schemas (`SYS`, `SYSTEM`, `XDB`, `MDSYS`, `CTXSYS`, … via `ALL_USERS.ORACLE_MAINTAINED='Y'`) plus
`PDBADMIN`. Not migrated (out of scope): indexes, `UNIQUE`/`CHECK` constraints, sequences, procedures/functions,
triggers, synonyms, materialized-view logic.

**ORA vs JDBC (both fully supported and tested).** Exasol recommends **OCI/ORA for performance**; **JDBC is the
documented fallback for large CLOB and INTERVAL columns.** The script auto-detects the connection and emits the
matching read: large `CLOB`/`NCLOB` stream to 2,000,000 chars over **JDBC** but are read with `TO_CHAR` (capped at
4000 chars) over **OCI**; native Exasol `INTERVAL` targets and the WKT→`GEOMETRY`/`BOOLEAN` conversions behave
differently per transport and are handled automatically. If you have large CLOBs or want native INTERVALs, use the
JDBC connection.

**Why some columns are read with a function on the source.** Verified live over both transports: neither transport
reads Oracle's non-scalar types as-is, so the generated IMPORT converts them on the Oracle side — `RAW`/`BLOB` via
`RAWTOHEX`(`/DBMS_LOB.SUBSTR`); `CLOB` via the raw LOB (JDBC) or `TO_CHAR` (OCI), `NCLOB` via `TO_CLOB`/`TO_CHAR`;
`BINARY_FLOAT`/`BINARY_DOUBLE` via `CAST(.. AS NUMBER)` with an `Inf`/`NaN`→`NULL` guard; `TIMESTAMP WITH TIME ZONE`
via `CAST(SYS_EXTRACT_UTC(..) AS TIMESTAMP)`; `INTERVAL` via `TO_CHAR`; `XMLTYPE` via `XMLSERIALIZE`; `JSON` via
`JSON_SERIALIZE`; `VECTOR` via `FROM_VECTOR`; `SDO_GEOMETRY` via `SDO_UTIL.TO_WKTGEOMETRY`; `BOOLEAN` via a
transport-matching `CASE`. Everything else (integers, fitting `NUMBER`, `CHAR`/`VARCHAR2`, `DATE`, `TIMESTAMP`)
transfers directly.

**NLS / encoding — the migration is NLS-independent.** Numbers, dates and timestamps are transferred **typed**
(binary), so they are immune to the `NLS_NUMERIC_CHARACTERS` (`.`/`,` decimal separator), `NLS_DATE_FORMAT` and
`NLS_TIMESTAMP_FORMAT` of **both** the Oracle and the Exasol session (verified in all four DE/US combinations).
Where a number must be rendered as text (`DECIMAL_OVERFLOW='VARCHAR'`), the decimal separator is forced to `.`.
Character data → Exasol `UTF8` (converted from any source `NLS_CHARACTERSET`; multibyte preserved). The output starts
with a commented header showing the source NLS settings for information.

**PARALLEL_STATEMENTS.** With `PARALLEL_STATEMENTS = N > 1`, each table's `IMPORT` is split into `N` parallel
`STATEMENT` clauses: if the table is **partitioned**, its partitions are distributed across the `N` statements by
**balanced bin-packing** (from `ALL_TAB_PARTITIONS` row counts); otherwise the table is split into `N` buckets via
**`ORA_HASH(ROWID, N-1)`**. Verified live on both transports (all rows loaded exactly once).

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"` table
of standardized, cross-database-comparable metrics (row count, per-column NULL counts, exact `NUMBER` MIN/MAX/SUM,
date/timestamp MIN/MAX to the second, DISTINCT counts) computed on **both** Oracle and Exasol, plus a
`DATABASE_MIGRATION."<schema>_MIG_CHK"` summary flagging each metric **`OK` / `DEVIATION`**. It is NLS-safe (numbers
typed, dates with a numeric mask, both sides `TO_CHAR`'d on Exasol). Review with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only the
objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [oracle_to_exasol.sql](oracle_to_exasol.sql) for more information!


### PostgreSQL

The [postgresql_to_exasol.sql](postgresql_to_exasol.sql) script generates the statements to migrate a PostgreSQL
database (**PostgreSQL 12 or newer**; tested with 14, 15, 16, 17 and 18) to Exasol v8. It runs on the **target**
Exasol database, reads the **source** metadata through a JDBC connection and **returns** the statements to
recreate and load the source. It changes nothing itself — you review the output and run it, in the order
returned. *(This script was previously named `postgres_to_exasol.sql`.)*

**Step by step**
* **Install** the script on the **target** database (run [postgresql_to_exasol.sql](postgresql_to_exasol.sql)
  once; it creates `DATABASE_MIGRATION.POSTGRESQL_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the latest PostgreSQL **`postgresql`** driver (42.7.11 or higher)
  ([Maven](https://mvnrepository.com/artifact/org.postgresql/postgresql)). See
  [Load data from PostgreSQL](https://docs.exasol.com/db/latest/loading_data/connect_sources/postgresql.htm).
* **Create a connection** on the target pointing at the source database. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it (a few seconds, depending on the number
  of tables). Invalid parameter values stop the script with a clear error.
* **Run the result set in ONE session, in the output order** — ideally with stop-on-error (EXAplus `-x`;
  EXAplus continues after errors by default). In EXAplus run `SET DEFINE OFF;` first when the output contains
  the character `&` (an `EXAPLUS` note says so); otherwise EXAplus treats `&name` as a substitution variable. The output switches the session to `TIME_ZONE = 'UTC'` before the
  IMPORTs and restores it at the end (see *Time zones*). Re-running the output replaces the target tables.

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.POSTGRESQL_TO_EXASOL(
    'POSTGRESQL_JDBC',  -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold all identifiers to UPPER case (PostgreSQL folds unquoted names to lower case, so nothing is lost); false => keep them as in PostgreSQL (quoted)
    '%',                -- SCHEMA_FILTER: source schema(s) as a LIKE pattern: 'public', 'sales%', '%' (all; system schemas always excluded). '_' is a wildcard too
    '%',                -- TABLE_FILTER: table(s) as a LIKE pattern: 'orders', 'fact%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'AUTO',             -- PARALLEL_STATEMENTS: 'AUTO' (recommended; per table ceil(sqrt(rows / 25000)), 2..VCPU/2 (4..64), at most half of the free PostgreSQL connections, then, from the node count on, the nearest multiple of the Exasol nodes within these limits), a number >= 1 (no per-table sizing), or 1 = no parallel reading. Parallel reading needs PostgreSQL 14+; each STATEMENT is a separate transaction - do not write to the source during the load
    250000,             -- PARALLEL_MIN_ROWS: tables with fewer estimated rows are read with one STATEMENT (default 250000); 0 => always split
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; keys stay metadata for the optimizer and BI tools), 'SET_AS_SOURCE' (enable the keys that are valid and enforced in PostgreSQL) or 'FORCE_ENABLE' (Exasol validates all keys)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate schema, table and column comments
    true,               -- GENERATE_VIEWS: true => list the source views as a commented manual-review section
    false,              -- MIGRATE_MATERIALIZED_VIEWS: false (default) => materialized views are only listed for review; true => migrate them as tables with their current content
    true,               -- GENERATE_PARTITION_BY: true => best-effort PARTITION BY from a single-column PostgreSQL partition key
    'BASE64',           -- BINARY_HANDLING: 'BASE64' (recommended; bytea as base64 text, up to 1,500,000 bytes) or 'SKIP' (load NULL)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; numeric(p > 36, s) -> DECIMAL(36, s') keeping the integer digits and rounding surplus fractional digits, unconstrained numeric -> DECIMAL(36,18) = at most 18 integer digits; larger values fail), 'DOUBLE' (nearest double) or 'VARCHAR' (lossless text)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => the IMPORT fails on a value > 2,000,000 characters; true => cut such values (json/array text may become invalid)
    'VARCHAR',          -- INTERVAL_HANDLING: 'VARCHAR' (recommended; lossless text) or 'INTERVAL' (native INTERVAL DAY TO SECOND(3) - millisecond precision, best-effort; month/year intervals fail)
    'FAIL',             -- TEMPORAL_OUT_OF_RANGE: 'FAIL' (recommended; the IMPORT fails on a value outside the Exasol range, incl. infinity and BC), 'NULL' (load NULL) or 'CLAMP' (clamp to the Exasol min/max)
    false               -- CHECK_MIGRATION: true => also generate the data validation (summary table "<schema>_MIG_CHK" in the script schema)
);
```

This script generates, in this order:
* a header and **notes** (`-- !!! …` = attention, `-- NOTE …` = information), e.g. renamed columns, row-level
  security, inheritance, foreign tables, materialized views, skipped defaults/keys, reserved column names
* `CREATE SCHEMA`, and per table `DROP TABLE IF EXISTS … CASCADE CONSTRAINTS` + `CREATE TABLE` (every type mapped,
  `NOT NULL`, column `DEFAULT`s)
* `PRIMARY KEY`s and `FOREIGN KEY`s (created disabled; composite keys supported; a key whose parent is not
  migrated is skipped with a note)
* with `GENERATE_PARTITION_BY`: `ALTER TABLE … PARTITION BY` (best-effort)
* schema, table and column `COMMENT`s (with `GENERATE_COMMENTS`)
* the **TIME ZONE** block (`ALTER SESSION SET TIME_ZONE = 'UTC'`) and the `IMPORT`s (typed transfer, parallel
  where configured)
* a **CONSTRAINT STATE** section for `SET_AS_SOURCE` / `FORCE_ENABLE`
* with `CHECK_MIGRATION`: a **DATA VALIDATION** section
* the restore of the session time zone
* with `GENERATE_VIEWS`: the source views as a **commented** manual-review section
* with `MIGRATE_MATERIALIZED_VIEWS`: the definitions of the migrated materialized views as comments (to rebuild the
  refresh logic), also when `GENERATE_VIEWS = false`

**Time zones.** `timestamp with time zone` is migrated **losslessly** to `TIMESTAMP(p) WITH LOCAL TIME ZONE`.
Exasol interprets values written into such a column in the **session** time zone, so the output switches the
session to `TIME_ZONE = 'UTC'` before the IMPORTs (with a prominent comment block) and restores the original zone
at the end; IMPORTs of tables with `timestamptz` carry the comment `-- requires session TIME_ZONE = 'UTC'`.
**Run the `ALTER SESSION` and the IMPORTs in the same session.** Afterwards every session sees the values in its
own time zone. The usable `timestamptz` range is `0001-01-02 … 9999-12-30 UTC` (values on the outermost day
cannot be displayed in every session time zone).

**Data types & limitations.** Mapping is by PostgreSQL type category, so **every type is covered**; built-in
types are recognised in `pg_catalog` only, and **domains (including nested domains) resolve to their base type**.
Integers map to `DECIMAL(5/10/19,0)`, `numeric(p,s)` to `DECIMAL(p,s)` (negative scale and scale > precision
included), `real`/`double precision` to `DOUBLE` (a `real` value arrives as the double nearest its PostgreSQL text, e.g. `0.1`), `money` to `DECIMAL(20,2)`, `boolean` to `BOOLEAN`. Character
columns are mapped to **`UTF8`**; `char > 2000` becomes `VARCHAR(n)`. `date` maps exactly, `timestamp(p)` keeps
full precision; `time`/`time with time zone → VARCHAR` (lossless text). `uuid → CHAR(36)`; **`bytea` → base64
text** (`BINARY_HANDLING`, strict base64, up to 1,500,000 bytes); `inet` → its output format; enums →
`VARCHAR(63)`; `json`/`jsonb`/`xml`, arrays, ranges, geometric, bit, `tsvector`, composite and extension types →
`VARCHAR` (faithful text). **`interval`** → `VARCHAR` (lossless) or native `INTERVAL DAY TO SECOND(3)`
(`INTERVAL_HANDLING`; millisecond precision, pure day-time intervals only; beyond 999,999,999 days a value follows
`TEMPORAL_OUT_OF_RANGE` like `infinity`). **`numeric` with > 36 digits or no declared precision** is
handled via `DECIMAL_OVERFLOW` (`CAP` rounds surplus fractional digits, `DOUBLE` stores the nearest double,
`VARCHAR` keeps the text). `NaN` and `±Infinity` become `NULL` (Exasol has no such values; columns under
`DECIMAL_OVERFLOW='VARCHAR'` keep the text `NaN` / `Infinity`).
**Exasol stores an empty string as `NULL`**: empty character values, empty `bytea` and other empty text values
become `NULL`. `NOT NULL` is therefore kept only on integer, money, date, timestamp and boolean columns - not on
`numeric` (a `NaN` becomes `NULL`) and not on date/timestamp columns under `TEMPORAL_OUT_OF_RANGE='NULL'`. Columns named `LEVEL`,
`ROWNUM`, `ROWID`, `CONNECT_BY_ISLEAF` or `CONNECT_BY_ISCYCLE` (not allowed in Exasol) get a trailing underscore.
Many PostgreSQL column names (`DATE`, `TIME`, `YEAR`, `VALUE`, `USER`, …) are **reserved words in Exasol** and
must be quoted in queries even after upper-casing; the output lists them. The IMPORT **fails loudly rather than
corrupting data** on a value > 2,000,000 characters (unless `TRUNCATE_LONG_STRINGS=true`), a numeric value with
more integer digits than its `CAP` column holds (`numeric(p > 36, s)` keeps up to 36 integer digits, `numeric`
without precision becomes `DECIMAL(36,18)` with 18 integer digits - use `DOUBLE` or `VARCHAR` for larger values), a date/timestamp outside the Exasol range incl. `infinity` and BC values
(`TEMPORAL_OUT_OF_RANGE='FAIL'`; `NULL` or `CLAMP` are available), and on values that are not valid UTF-8
(`SQL_ASCII` databases). **Always excluded**: the PostgreSQL **system schemas** (`pg_catalog`,
`information_schema` and every schema whose name starts with `pg_`) and **extension-owned tables** (e.g. PostGIS
`spatial_ref_sys`, listed as a note). Not migrated (out of scope): indexes, `UNIQUE`/`CHECK`/exclusion
constraints, sequences, identity behaviour (identity columns carry their values, inserts must supply them),
functions/procedures/triggers, foreign tables, users/roles/privileges.

**Parallel import.** Leave `PARALLEL_STATEMENTS = 'AUTO'` - it is the recommended setting and needs no tuning: for
every table the script picks a number of parallel `STATEMENT` clauses close to the fastest one, from the size of the
table, the size of the Exasol cluster and the free PostgreSQL connections (tables below `PARALLEL_MIN_ROWS`, default
250,000 rows, are read with one STATEMENT; the exact rule is in the script header). Each STATEMENT reads its own part of
the table (exact 1:1; PostgreSQL 14 or newer, no primary key or index needed). **Do not write to the source tables
during the load** (or read from a hot standby with replay paused): every STATEMENT is a separate transaction, so
changed rows could be duplicated or missed. If other applications work on the same source at the same time, it can
be helpful to set `PARALLEL_STATEMENTS` lower.

**Benchmark.** Exasol with 4 nodes (4 x AWS r8a.4xlarge, 64 vCPUs), PostgreSQL 18 on one r8a.4xlarge (16 cores) in the
same AWS availability zone, one table with 10 columns:

| Table | `AUTO` | 1 STATEMENT | faster |
|---|---|---|---|
| 720 million rows (93 GB) | **2 min 34 s** (32 STATEMENTs) | about 62 min (extrapolated) | 24x |
| 72 million rows (9.3 GB) | **20.0 s** (32) | 6 min 14 s | 19x |
| 7.2 million rows | **5.1 s** (16) | 37.7 s | 7.4x |
| 720,000 rows | **2.1 s** (8) | 4.8 s | 2.3x |
| 250,000 rows | **1.6 s** (4) | 2.5 s | 1.5x |

A 100 GB table loads in less than 3 minutes instead of about an hour; tables without a primary key load just as fast.

**Partitioning and inheritance.** Declarative partitions are read through their partitioned **parent**, which
becomes one Exasol table. A single-column partition key on a partitionable Exasol type (numeric, date,
timestamp, boolean, interval) becomes `ALTER TABLE … PARTITION BY`; other keys are listed as a note. Legacy
`INHERITS` hierarchies are read with `FROM ONLY`, so every table keeps exactly its own rows (a note names the
children; a query on the parent no longer includes the children rows in Exasol).

**Materialized views (`MIGRATE_MATERIALIZED_VIEWS=true`).** Materialized views are migrated as tables with
their current content — a snapshot as of the last `REFRESH`; Exasol does not refresh it. The definition is kept
in the view review section.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the output computes standardized,
cross-database-comparable metrics on **both** PostgreSQL and Exasol (row count, per-column NULL and distinct
counts, numeric MIN/MAX/SUM, date/timestamp MIN/MAX, timestamptz MIN/MAX in UTC, character length MIN/MAX,
rounded values, invalid JSON) and inserts them into the summary table `"<schema>_MIG_CHK"` **in the script
schema** (`DATABASE_MIGRATION`), one row per metric with an **`OK` / `DEVIATION`** status. Re-running the output
replaces the rows of the re-migrated tables only. Review deviations with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`. The section sets
`TIME_ZONE = 'UTC'` itself, so it can be re-run on its own (together with the final restore row). It computes `count(distinct)` per column on the source
(a full scan per table) and needs `CREATE TABLE`, `INSERT` and `DELETE` on the script schema for non-DBA users.
Known false positive: `json` (not `jsonb`) values with invalid unicode escapes count as `INVALID_JSON` in Exasol.

**Known limits.** Dates/timestamps between 1582-10-05 and 1582-10-14 (Julian/Gregorian gap) arrive shifted by the
JDBC transfer. `citext` columns and columns with a nondeterministic collation compare case-insensitively in
PostgreSQL but binary in Exasol (a note names them; foreign keys on them may not be enable-able). TimescaleDB
hypertables are not migrated as one table (a note says so). A `TABLE_FILTER` that names a single partition matches
nothing, because partitions are migrated through their parent. Exasol `DOUBLE` rejects the largest IEEE values (about 1.7977e308) and
`DECIMAL_OVERFLOW='DOUBLE'` cannot hold a `numeric` beyond that range - such a value makes the IMPORT fail. A primary
key on a text column that contains an empty string, or a `numeric` key that holds `NaN`, loads but cannot be enabled
in Exasol (both become `NULL`), and Exasol also
refuses to enable a primary key whose values differ only by trailing blanks (`'a'` / `'a '`), although `=` and
`DISTINCT` treat them as different. Summary tables
`<table>_MIG_CHK` that older releases of this script created in the target schemas are not removed - drop them
manually.

**Privileges / visibility:** the source metadata and data are read **through the connection user**. Tables the
user may not read fail at IMPORT; **row-level security filters rows silently** — use a user with `BYPASSRLS`,
or add `options=-c%20row_security%3Doff` to the JDBC URL so that filtering makes the IMPORT fail instead.

See the header of [postgresql_to_exasol.sql](postgresql_to_exasol.sql) for more information!

### Redshift

See script [redshift_to_exasol.sql](redshift_to_exasol.sql)

### S3

The script [s3_to_exasol.sql](s3_to_exasol.sql) looks different than the other import scripts. It's made to load data from S3 in parallel and needs some preparation before you can use it. See [our documentation](https://docs.exasol.com/loading_data/loading_data_from_amazon_s3_in_parallel.htm) for detailed instructions.
If you just want to import a single file, see 'Import from [CSV](#csv)' above.


### SAP HANA

The [saphana_to_exasol.sql](saphana_to_exasol.sql) script generates the statements to migrate an **SAP HANA**
database (verified on SAP HANA 2.0 SPS08) to Exasol v8. It runs on the **target** Exasol database, reads the
**source** metadata through a JDBC connection (native `SYS.*` catalog) and **returns** the statements to recreate
and load the source. It changes nothing itself — you review the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [saphana_to_exasol.sql](saphana_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.SAPHANA_TO_EXASOL`).
* **Install the SAP HANA JDBC driver in BucketFS** — **required before the connection can be created:**
    1. Download the SAP HANA JDBC driver **`ngdbc`** (`ngdbc-2.x.jar`) from Maven:
       [com.sap.cloud.db.jdbc:ngdbc](https://mvnrepository.com/artifact/com.sap.cloud.db.jdbc/ngdbc). SAP's driver
       documentation: [SAP HANA JDBC driver](https://help.sap.com/docs/SAP_HANA_CLIENT/f1b440ded6144a54ada97ff95dac7adf/ff15928cf5594d78b841fbbe649f04b4.html).
    2. Create a plain-text `settings.cfg` with exactly this content:
       ```
       DRIVERNAME=SAPHANA
       DRIVERMAIN=com.sap.db.jdbc.Driver
       PREFIX=jdbc:sap:
       NOSECURITY=YES
       FETCHSIZE=100000
       INSERTSIZE=-1
       ```
    3. Upload both `ngdbc-2.x.jar` and `settings.cfg` to BucketFS (Exasol "add a JDBC driver":
       [on-premise guide](https://docs.exasol.com/db/latest/administration/on-premise/manage_drivers/add_jdbc_driver.htm)
       · [SaaS guide](https://docs.exasol.com/db/latest/administration/manage_drivers/add_jdbc_driver.htm)).
       On-premise example (set `WRITE_PW` and `DATABASE_NODE_IP`):
       ```bash
       curl -k -X PUT -T settings.cfg     https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/saphana/settings.cfg
       curl -k -X PUT -T ngdbc-2.29.7.jar https://w:$WRITE_PW@$DATABASE_NODE_IP:2581/default/drivers/jdbc/saphana/ngdbc-2.29.7.jar
       ```
* **Create a connection** on the target pointing at the SAP HANA source. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it.
* **Copy the result set** into another session and execute the statements **in the output order** (the CONSTRAINT
  STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.SAPHANA_TO_EXASOL(
    'SAPHANA_JDBC',     -- CONNECTION_NAME: JDBC connection to the SAP HANA source
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes; false => keep verbatim/quoted
    '%',                -- SCHEMA_FILTER: source schema(s): 'MYSCHEMA', 'APP_%', '%' (all; system schemas always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'MY_TABLE', 'MY_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate SAP HANA comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; fixed DECIMAL>36 -> DECIMAL(36,s), floating DECIMAL/SMALLDECIMAL -> DOUBLE), 'DOUBLE' (~15 digits) or 'VARCHAR' (lossless text)
    'HEX',              -- BINARY_HANDLING: 'HEX' (recommended; BINARY/VARBINARY/BLOB migrated losslessly as hex text via BINTOHEX) or 'SKIP' (load NULL)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    false,              -- INCLUDE_SYSTEM_SCHEMA: false (recommended) => exclude the SYSTEM (DBA) schema; true => also migrate SYSTEM (SYS/_SYS_*/SAP_*/HANA_*/PUBLIC are always excluded)
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build "<table>_MIG_CHK" metric tables + a "<schema>_MIG_CHK" summary (source vs target) for post-load validation
);
```

This script generates, in this order: `CREATE SCHEMA` / `CREATE TABLE` (every type mapped, plus `NOT NULL` and
`DEFAULT`s); `PRIMARY KEY`s and `FOREIGN KEY`s (created disabled, composite supported); table & column `COMMENT`s;
the `IMPORT`s; a **CONSTRAINT STATE** section to run after the load; the source views as a **commented** review
section; and (with `CHECK_MIGRATION`) a **DATA VALIDATION** section.

**Data types & limitations.** *Every* SAP HANA type was CREATE-probed live; all are covered (no silent drops).
`TINYINT` (unsigned 0–255) → `DECIMAL(3,0)`; `SMALLINT`/`INTEGER`/`BIGINT` → `DECIMAL(5/10/19,0)`; fixed
`DECIMAL(p,s)` → `DECIMAL(p,s)` (`p > 36` → `DECIMAL_OVERFLOW`); **`DECIMAL` without scale and `SMALLDECIMAL` are
floating-point decimals** → `DOUBLE` (or `VARCHAR`, `DECIMAL_OVERFLOW`); `REAL`/`DOUBLE`/`FLOAT` → `DOUBLE`.
`CHAR`/`NCHAR` → `CHAR` `UTF8` (>2000 → `VARCHAR`); `VARCHAR`/`NVARCHAR`/`ALPHANUM`/`SHORTTEXT` → `VARCHAR` `UTF8`;
`CLOB`/`NCLOB`/`TEXT`/`BINTEXT` → `VARCHAR(2000000)`. `DATE` → `DATE`; **`TIME`** → `VARCHAR(8)` (Exasol has no
`TIME` type); `SECONDDATE` → `TIMESTAMP(0)`; **`TIMESTAMP`** → `TIMESTAMP(7)` (full 7 fractional digits preserved);
`BOOLEAN` → `BOOLEAN`. **`BINARY`/`VARBINARY`/`BLOB`** → `VARCHAR` **hex** (`BINARY_HANDLING`). **`ST_POINT`/
`ST_GEOMETRY`** → `GEOMETRY` (WKT; SRID not carried). A `VARCHAR(2000000)` catch-all covers anything unexpected.
The IMPORT **fails loudly rather than corrupting data** when a fixed `DECIMAL` needs > 36 digits under
`DECIMAL_OVERFLOW='CAP'`, when a hex-encoded binary would exceed 2,000,000 chars, or when a character/LOB value
exceeds 2,000,000 chars (unless `TRUNCATE_LONG_STRINGS=true`). **Always excluded** (only real user data): the SAP
HANA system schemas `SYS`, `_SYS_*`, `SAP_*`, `HANA_*`, `PUBLIC`, `UIS`; the DBA schema `SYSTEM` is excluded unless
`INCLUDE_SYSTEM_SCHEMA=true`. Not migrated (out of scope): indexes, `UNIQUE`/`CHECK` constraints, sequences,
procedures/functions, triggers, synonyms, and HANA partitioning (physical/distribution-oriented; no value-based
Exasol equivalent).

**Why some columns are read with a function on the source.** Verified live with the SAP HANA JDBC driver (`ngdbc`):
the driver cannot transfer some types directly, so the generated IMPORT reads them as text — `BINARY`/`VARBINARY`/
`BLOB` (raw "JDBC type unknown") via `BINTOHEX(..)`; `ST_POINT`/`ST_GEOMETRY` via `"col".ST_AsText()` (WKT);
`NCLOB`/`TEXT`/`BINTEXT` via `TO_NVARCHAR(..)`; **`TIME` (which the driver returns as a TIMESTAMP with *today's*
date!) via `TO_VARCHAR(..)` → `HH:MI:SS`**; floating `DECIMAL`/`SMALLDECIMAL` in `VARCHAR` mode via `TO_VARCHAR(..)`.
Everything else (integers, fixed `DECIMAL`, `REAL`/`DOUBLE`, all char types, `CLOB`, `DATE`, `SECONDDATE`,
`TIMESTAMP` with full microseconds, `BOOLEAN`) transfers directly.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table of standardized, cross-database-comparable metrics (row count, per-column NULL counts, exact integer/decimal
MIN/MAX/SUM — never floating decimal/REAL/DOUBLE, date/timestamp MIN/MAX to the second, DISTINCT counts) computed on
**both** SAP HANA and Exasol, plus a `DATABASE_MIGRATION."<schema>_MIG_CHK"` summary flagging each metric **`OK` /
`DEVIATION`**. Review with `SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees only
the objects that user may access. **To migrate everything, use a user with sufficient privileges on the source.**

See the header of [saphana_to_exasol.sql](saphana_to_exasol.sql) for more information!


### Snowflake

The [snowflake_to_exasol.sql](snowflake_to_exasol.sql) script generates the statements to migrate **Snowflake**
databases to Exasol v8 (verified on Snowflake 10.42.104, Snowflake JDBC driver 4.4.1). It runs on the **target** Exasol
database, reads the **source** metadata through a JDBC connection and **returns** the statements to recreate and load the
source. It changes nothing itself — you review the output and run it, in the order returned.

**Step by step**
* **Install** the script on the **target** database (run [snowflake_to_exasol.sql](snowflake_to_exasol.sql) once; it
  creates `DATABASE_MIGRATION.SNOWFLAKE_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: `snowflake-jdbc` 4.x (verified with 4.4.1) from
  [Maven](https://mvnrepository.com/artifact/net.snowflake/snowflake-jdbc) (`settings.cfg`:
  `DRIVERMAIN=net.snowflake.client.api.driver.SnowflakeDriver`), see
  [Load data from Snowflake](https://docs.exasol.com/db/latest/loading_data/connect_sources/snowflake.htm).
* **Create a connection** on the target. The URL needs `QUOTED_IDENTIFIERS_IGNORE_CASE=false` (the script stops when the
  session has it set to TRUE), `warehouse=`, `db=` and the result format:
  * `JDBC_QUERY_RESULT_FORMAT=ARROW` (recommended, faster - the loads took 22-30 % less time in the tests): needs the
    Exasol database parameter `-etlJdbcJavaEnv=--add-opens=java.base/java.nio=ALL-UNNAMED` once (see below); without
    it ARROW fails in the Exasol JVM.
  * `JDBC_QUERY_RESULT_FORMAT=JSON`: works without any database change.

  Both formats deliver the same values. Examples (programmatic access token, key pair) and a connection test are at the
  bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** and run it (18-40 s for one database: it reads the metadata with a
  few JDBC queries). Invalid parameter values stop the script with a clear error.
* **Run the result set in ONE session, in the output order** — ideally with stop-on-error (EXAplus `-x`). In EXAplus run
  `SET DEFINE OFF;` first when the output contains `&` (a note says so). The output sets `TIME_ZONE = 'UTC'` and
  `NLS_TIMESTAMP_FORMAT` before the IMPORTs and restores both at the end. Re-running the output replaces the target tables.

**Database parameter for ARROW** (once, on a cluster node as `root` or a member of `exadbadm`, e.g. after
`c4 connect -i <play_id> -s cos`; the database is down between stop and start). Example with two existing parameters:

```bash
confd_client db_info db_name: <db>     # line "params": the current parameters, e.g. -etlCheckCertsDefault=0 -etlJdbcJavaEnv=-Xmx2048M
confd_client db_stop db_name: <db>
confd_client db_configure db_name: <db> params: ['']
confd_client db_configure db_name: <db> params_add: '[-etlCheckCertsDefault=0 -etlJdbcJavaEnv=-Xmx2048M:;--add-opens=java.base/java.nio=ALL-UNNAMED]'
confd_client db_info db_name: <db>     # check "params"
confd_client db_start db_name: <db>
```

* `params: ['']` empties the list, `params_add` sets it again - so it must contain **all** current parameters.
* No space inside a value: the list is space-separated, the rest would become an unknown parameter and the database
  would not start.
* Only one `-etlJdbcJavaEnv` entry counts (the last one): combine Java options with `:;` as above. Without other Java
  options: `-etlJdbcJavaEnv=--add-opens=java.base/java.nio=ALL-UNNAMED`. `--add-opens` has two hyphens.
* To remove it again: the same steps, with the list without `:;--add-opens=java.base/java.nio=ALL-UNNAMED`.

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.SNOWFLAKE_TO_EXASOL(
    'SNOWFLAKE_JDBC',   -- CONNECTION_NAME
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold all identifiers to UPPER case
    'MY_DATABASE',      -- DB_FILTER: database name(s) or LIKE pattern(s), comma separated; '%' = every database the role sees, incl. shares such as SNOWFLAKE_SAMPLE_DATA
    '%',                -- SCHEMA_FILTER: schema name(s) or LIKE pattern(s) ('%' = all; case-sensitive, unquoted names are upper case)
    '%',                -- TABLE_FILTER: table name(s) or LIKE pattern(s)
    '',                 -- TARGET_SCHEMA: '' (recommended) => the source schema name; '"MySchema"' => this exact name
    false,              -- FLATTEN_DB_TO_SCHEMA: false => "schema"."table"; true => "database_schema"."table" (several databases)
    'AUTO',             -- PARALLEL_STATEMENTS: 'AUTO' (recommended; per table ceil(sqrt(rows / 25000)), 2..VCPU/2 (4..64), at most 8 per Exasol node and at most max(8, ceil(rows / 15000000)), a HASH split at most 8, then, from the node count on, the nearest multiple of the Exasol nodes within these limits), a number >= 1 (no per-table sizing), or 1 = one STATEMENT per table. Do not write to the source during the load
    250000,             -- PARALLEL_MIN_ROWS: tables with fewer rows are read with one STATEMENT
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended), 'SET_AS_SOURCE' (enforced keys of hybrid tables) or 'FORCE_ENABLE'
    true,               -- GENERATE_COMMENTS: schema, table and column comments
    true,               -- GENERATE_VIEWS: views, materialized views and dynamic tables as a commented review section
    false,              -- MIGRATE_MATERIALIZED_VIEWS: true => copy their rows as tables (snapshot)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended), 'DOUBLE' or 'VARCHAR' for NUMBER(p > 36)
    true,               -- NUMBER_FAST_RAW: true (recommended) => NUMBER read raw; a scale-0 value outside the 64-bit integer range fails loudly
    'HEX',              -- BINARY_HANDLING: 'HEX' (hex text) or 'SKIP'
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => a value > 2,000,000 characters fails the IMPORT
    'FAIL',             -- TEMPORAL_OUT_OF_RANGE: 'FAIL' (recommended), 'NULL' or 'CLAMP' for years outside the Exasol range
    false               -- CHECK_MIGRATION: true => data validation into DATABASE_MIGRATION."<schema>_MIG_CHK"
);
```

This script generates, in this order:
* a header and **notes** (`-- !!! …` = attention, `-- NOTE …` = information)
* `CREATE SCHEMA`, and per table `DROP TABLE IF EXISTS … CASCADE CONSTRAINTS` + `CREATE TABLE`
* `PRIMARY KEY`s and `FOREIGN KEY`s (created disabled), schema, table and column `COMMENT`s
* the TIME ZONE block and the `IMPORT`s, a **CONSTRAINT STATE** section for `SET_AS_SOURCE` / `FORCE_ENABLE`
* with `CHECK_MIGRATION`: a **DATA VALIDATION** section; then the restore of the session settings
* with `GENERATE_VIEWS`: views, materialized views and dynamic tables as a **commented** review section (the
  definitions of migrated dynamic tables and materialized views are always listed)

**Time zones.** `TIMESTAMP_LTZ` / `TIMESTAMP_TZ` become `TIMESTAMP(n) WITH LOCAL TIME ZONE` (the instant is kept, the
offset of a TZ value is not). Run the `ALTER SESSION SET TIME_ZONE = 'UTC'` and the IMPORTs in the same session.

**Exact data.** `FLOAT` values arrive bit-exactly with both result formats (JSON alone would keep only about 10 digits; inf / NaN
become NULL, Exasol accepts at most ±1.7976e308). Timestamps are transferred as text and keep their exact value for
every year. `NUMBER(p > 36)` keeps its scale under `CAP` (a scale above 35 is rounded, a note names such columns).
Years outside the Exasol range fail loudly by default (Snowflake accepts year 0). `VARIANT` / `OBJECT` / `ARRAY` /
`GEOGRAPHY` / `VECTOR` become JSON / WKT text, `TIME` text, `DECFLOAT` exact text, `BINARY` hex text, `FILE` the JSON of
its file reference. Empty strings arrive as NULL (Exasol), so `NOT NULL` is kept only on DECIMAL, BOOLEAN, DATE and
TIMESTAMP targets (not on FLOAT / DOUBLE, TIME or text columns, and not on DATE / TIMESTAMP columns under
`TEMPORAL_OUT_OF_RANGE = 'NULL'`).

**Parallel import.** Leave `PARALLEL_STATEMENTS = 'AUTO'` - it is the recommended setting and needs no tuning: for
every table the script picks the number of parallel `STATEMENT` clauses from the size of the table and the size of the
Exasol cluster - more STATEMENTs pay off only for large tables (tables below `PARALLEL_MIN_ROWS`, default 250,000 rows,
are read with one STATEMENT; the exact rule is in the script header). Each STATEMENT reads a range of the clustering
key or of a single-column primary key (exact 1:1). A table without such a column, or with too few or too unevenly
spread values in it, is read in `HASH` buckets, at most 8 with `AUTO`, because every such STATEMENT reads the whole
table. A `PARALLEL` note names the method and the number per table. Very large tables use up to 8 STATEMENTs per
Exasol node; each STATEMENT runs its own JDBC driver process (about 1.5-2 CPU cores and the Java memory set by
`etlJdbcJavaEnv`) - on nodes with little free memory set `PARALLEL_STATEMENTS` lower. Every STATEMENT is a separate
Snowflake query: **do not write to the source tables during the load**.
Two measured hints: for a table of 250 million rows without a suitable column (`HASH`), a fixed
`PARALLEL_STATEMENTS = 16` was about 10 % faster than AUTO's 8 on a Medium warehouse, but slower on X-Small (larger
warehouses were not measured at this size). A very wide table with few rows (below `PARALLEL_MIN_ROWS`, but gigabytes
of data) is read with one STATEMENT - generate it in a separate call (`TABLE_FILTER`) with `PARALLEL_MIN_ROWS = 0` and
e.g. `PARALLEL_STATEMENTS = 8` (measured: 120,000 rows of 40 KB, 81 s -> 30 s).

**Benchmark.** Exasol with 4 nodes (4 x AWS r8a.4xlarge, 64 vCPUs), Snowflake Enterprise in AWS eu-central-1 with a
Medium warehouse (Gen2), one table with 10 columns and a primary key:

| Table | `AUTO` | 1 STATEMENT | faster |
|---|---|---|---|
| 720 million rows (14.1 GB in Snowflake) | **3 min 55 s** (32 STATEMENTs) | about 29 min (extrapolated) | 7.4x |
| 72 million rows (1.4 GB) | **40.4 s** (8) | 2 min 54 s | 4.3x |
| 7.2 million rows | **13.3 s** (8) | 21.7 s | 1.6x |
| 720,000 rows | **8.3 s** (8) | 8.4 s | 1.0x |
| 250,000 rows | **4.2 s** (4) | 5.7 s | 1.3x |

Times are the load alone; the generator call takes another 20-40 s. A Small or Medium warehouse gives the best value
(720 million rows with 32 STATEMENTs: 5 min 46 s / 3 min 55 s for about USD 1.0 / 1.4), Large when time matters;
X-Large was hardly faster, because the Exasol cluster was the limit. These loads used `JDBC_QUERY_RESULT_FORMAT=JSON`;
with `ARROW` the same loads took 22-30 % less time (side by side, 720 million rows: Medium 3 min 5 s instead of
3 min 58 s, X-Small 6 min 41 s instead of 9 min 31 s). Verified on Snowflake 10.42.104 with the Snowflake JDBC driver
4.4.1 and Exasol 2025.1.17.

**Use a dedicated migration role.** It must read every object to migrate (USAGE on the warehouse, the databases and
the schemas, SELECT on the tables / views / materialized views, and the privileges to read the policy references -
otherwise a `POLICIES NOT CHECKED` warning) and it must be **exempted by every row access and masking policy**. In
Snowflake even `ACCOUNTADMIN` is subject to these policies unless the policy body exempts the role (verified: it saw 2
of 4 rows and masked values), so an admin user alone is not enough - the policy owner must exempt the migration role
(or detach the policies for the duration of the migration). The output names every affected table and column
(`ROW ACCESS POLICY` / `MASKING POLICY` warnings), and `CHECK_MIGRATION` shows filtered rows as a `ROW_CNT_CATALOG`
deviation.

**Table kinds.** Dynamic tables are copied as tables (their definition is listed for review), materialized views only
with `MIGRATE_MATERIALIZED_VIEWS`; external and event tables are not migrated; views are listed for manual review.

**Migration check (`CHECK_MIGRATION=true`).** Row counts (incl. the catalog row count, which reveals row access
policies), NULL / distinct counts, numeric MIN / MAX / SUM, date/time MIN / MAX (UTC for LTZ/TZ), FLOAT MIN / MAX
bit-exactly and text lengths are compared on both sides; review with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" IN ('INCOMPLETE', 'DEVIATION');`. The check reads
every source table again (warehouse time).

**Not migrated (out of scope):** views (only listed), external and event tables, sequences, stages, streams, tasks,
pipes, functions / procedures, tags, policies, users, roles and grants; `UNIQUE` constraints.

**Known limits.** The 10 days 1582-10-05 … 1582-10-14 do not exist in Exasol (DATE values there arrive 10 days later,
timestamps as 1582-10-15); `CHECK_MIGRATION` compares only MIN / MAX of date/time columns. A STATEMENT of 131,072 bytes
or more is rejected by Exasol (a `SIZE LIMIT` note names such tables; with the exact FLOAT path about 440 FLOAT columns
with 30-character names fit). A primary key with an empty string value cannot be enabled (`''` is `NULL`). Comments and
`DEFAULT` texts are copied as they are: with `?` or a colon / backslash before a quote, DbVisualizer may ask for
parameter values - disable its parameter substitution for that run.

**Privileges (Exasol side):** the user needs the system privilege `IMPORT`, the connection granted with
`GRANT CONNECTION` (`ACCESS ON CONNECTION` is not enough), `CREATE SCHEMA` / `CREATE TABLE` for the target, and for
`CHECK_MIGRATION` the right to create tables in the script schema.

See the header of [snowflake_to_exasol.sql](snowflake_to_exasol.sql) for the complete type mapping and limits.


### SQL Server

The [sqlserver_to_exasol.sql](sqlserver_to_exasol.sql) script generates the statements to migrate Microsoft
SQL Server **or Azure SQL** databases (**SQL Server 2017, 2019, 2022 and 2025** tested; SQL Server 2016 best
effort; Azure SQL Managed Instance and Azure SQL Database) to Exasol v8. It runs on the **target** Exasol database,
reads the **source** metadata through a JDBC connection and **returns** the statements to recreate and load the
source. It changes nothing itself — you review the output and run it, in the order returned. *(This script
replaces the former `azure_sql_to_exasol.sql`.)*

**Step by step**
* **Install** the script on the **target** database (run [sqlserver_to_exasol.sql](sqlserver_to_exasol.sql)
  once; it creates `DATABASE_MIGRATION.SQLSERVER_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the latest Microsoft **`mssql-jdbc`** driver (13.6.0 or higher)
  ([Maven](https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc)). **Do not use the obsolete
  jTDS driver.** For Microsoft Entra ID authentication also install
  [`azure-identity`](https://mvnrepository.com/artifact/com.azure/azure-identity) with its dependencies. See
  [Load data from SQL Server](https://docs.exasol.com/db/latest/loading_data/connect_sources/sql_server.htm).
* **Create a connection** on the target pointing at the source. Ready-to-edit `CREATE CONNECTION` examples
  (on premises, Azure SQL, Entra ID service principal) and a connection test are at the bottom of the script.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it (about 15-20 seconds, hardly depending on the number
  of tables: it reads the source catalog with a series of JDBC queries). Invalid parameter values stop the script
  with a clear error.
* **Run the result set in ONE session, in the output order** — ideally with stop-on-error (EXAplus `-x`;
  EXAplus continues after errors by default). In EXAplus run `SET DEFINE OFF;` first when the output contains
  the character `&` (a note says so). The output switches the session to `TIME_ZONE = 'UTC'` before the IMPORTs
  and restores it at the end (see *Time zones*). Re-running the output replaces the target tables.

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.SQLSERVER_TO_EXASOL(
    'SQLSERVER_JDBC',   -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    false,              -- DB2SCHEMA: false (recommended) => "schema"."table"; true => "database"."schema_table" (several databases at once)
    'my_database',      -- DB_FILTER: database name(s) or LIKE pattern(s), comma separated: 'sales', 'db1, db2', 'dwh%' (system databases only when named exactly)
    '%',                -- SCHEMA_FILTER: schema name(s) or LIKE pattern(s): 'dbo', 'sales%', '%' (all; '_' and '%' are wildcards)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema (or database) name; '"MySchema"' => this exact name; at most 128 characters
    '%',                -- TABLE_FILTER: table name(s) or LIKE pattern(s): 'orders', 'fact%', '%' (all)
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold all identifiers to UPPER case; false => keep them as in SQL Server (quoted)
    'AUTO',             -- PARALLEL_STATEMENTS: 'AUTO' (recommended; per table ceil(sqrt(rows / 25000)), 2..VCPU/2 (4..64), at most 2 x / 1 x the SQL Server processor count, then, from the node count on, the nearest multiple of the Exasol nodes within these limits), a number >= 1 (no per-table sizing), or 1 = one STATEMENT per table. Do not write to the source during the load
    250000,             -- PARALLEL_MIN_ROWS: tables with fewer rows are read with one STATEMENT (default 250000); 0 => split every table that can be split
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; keys stay metadata for BI tools), 'SET_AS_SOURCE' (enable keys that are enabled and trusted in SQL Server) or 'FORCE_ENABLE' (Exasol validates all keys)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate MS_Description comments of schemas, tables and columns
    true,               -- GENERATE_VIEWS: true => list the source views as a commented manual-review section
    false,              -- MIGRATE_INDEXED_VIEWS: false (default) => indexed views are only listed; true => migrate their stored rows as tables (a snapshot - Exasol does not maintain them)
    true,               -- GENERATE_PARTITION_BY: true => PARTITION BY from the SQL Server partitioning column when its Exasol type allows it
    'HASHTYPE',         -- BINARY_HANDLING: 'HASHTYPE' (recommended; binary(n <= 1024) and rowversion -> HASHTYPE, other binary -> hex text), 'HEX' (all binary as hex text) or 'SKIP' (binary columns are not migrated)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; decimal(p > 36, s) -> DECIMAL(36, s), a scale above 35 is rounded to 35; values with more than 36 - s integer digits fail), 'DOUBLE' (nearest double) or 'VARCHAR' (lossless text)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => the IMPORT fails on a value > 2,000,000 characters; true => cut such values (xml/json may become invalid)
    'FAIL',             -- TEMPORAL_OUT_OF_RANGE: 'FAIL' (recommended; the IMPORT fails on a datetimeoffset value outside 0001-01-02 .. 9999-12-30 UTC), 'NULL' (load NULL) or 'CLAMP' (clamp to that range)
    false               -- CHECK_MIGRATION: true => also generate the data validation (summary table "<schema>_MIG_CHK" in the script schema)
);
```

This script generates, in this order:
* a header and **notes** (`-- !!! …` = attention, `-- NOTE …` = information), e.g. skipped tables or columns,
  row-level security, data masking, graph / ledger / temporal / memory-optimized tables, indexed views,
  defaults that cannot be migrated, reserved column names
* `CREATE SCHEMA`, and per table `DROP TABLE IF EXISTS … CASCADE CONSTRAINTS` + `CREATE TABLE` (every type mapped,
  `NOT NULL`, column `DEFAULT`s)
* `PRIMARY KEY`s and `FOREIGN KEY`s (created disabled; composite and cross-schema keys supported)
* with `GENERATE_PARTITION_BY`: `ALTER TABLE … PARTITION BY` (best-effort)
* schema, table and column `COMMENT`s (with `GENERATE_COMMENTS`)
* the **TIME ZONE** block (`ALTER SESSION SET TIME_ZONE = 'UTC'`) and the `IMPORT`s (typed transfer, parallel
  where configured)
* a **CONSTRAINT STATE** section for `SET_AS_SOURCE` / `FORCE_ENABLE`
* with `CHECK_MIGRATION`: a **DATA VALIDATION** section
* the restore of the session time zone
* with `GENERATE_VIEWS`: the source views as a **commented** manual-review section (T-SQL is not translated)

**Time zones.** `datetimeoffset(n)` is migrated to `TIMESTAMP(n) WITH LOCAL TIME ZONE`: the **instant** is kept
exactly, the original offset (`+02:00`) is not. The values are transferred as UTC; Exasol interprets values written
into such a column in the **session** time zone, so the output switches the session to `TIME_ZONE = 'UTC'` before
the IMPORTs (with a prominent comment block) and restores the original zone at the end. **Run the `ALTER SESSION`
and the IMPORTs in the same session.** Afterwards every session sees the values in its own time zone. `date`,
`datetime`, `datetime2` and `smalldatetime` have no time zone; their full range (up to `9999-12-31`) is transferred
unchanged. The usable `datetimeoffset` range is `0001-01-02 … 9999-12-30 UTC` (values on the outermost day cannot be
displayed in every session time zone); `TEMPORAL_OUT_OF_RANGE` applies to values outside it: `FAIL` (the IMPORT fails
and names the column and the value), `NULL` or `CLAMP` (the nearest value of the range - e.g. for a `9999-12-31` "open
end"). Under `CLAMP` or `NULL` a primary key on such a column cannot be enabled when out-of-range values exist (a note
says so).

**Data types & limitations.** Mapping is by the base system type, so **alias types resolve to their base type**.
Integers map to `DECIMAL(3/5/10/19,0)`, `bit` to `DECIMAL(1,0)`, `decimal/numeric(p ≤ 36, s)` to `DECIMAL(p,s)`,
`money`/`smallmoney` to `DECIMAL(19,4)`/`DECIMAL(10,4)`, `float`/`real` to `DOUBLE`. `date → DATE`,
`datetime → TIMESTAMP(3)`, `smalldatetime → TIMESTAMP(0)`, `datetime2(n) → TIMESTAMP(n)`; `time(n) → VARCHAR(16)`
(Exasol has no TIME type). Character columns are mapped to **`UTF8`**; non-UTF-8 code-page columns are converted
by SQL Server itself, so every character arrives as SQL Server shows it; `char/nchar > 2000` becomes `VARCHAR(n)`.
`uniqueidentifier → CHAR(36)`. `binary(n ≤ 1024)` and `rowversion` → `HASHTYPE`, other binary types → hex text
(`BINARY_HANDLING`, at most 1,000,000 bytes per value). `xml`, `json`, `vector`, `sql_variant` (its value as text,
numbers with full precision) and `hierarchyid` (`/1/2/`) → `VARCHAR`. `geometry`/`geography` → `GEOMETRY`
(2-D WKT: Z/M values and SRIDs are not kept, curves become line approximations, a geography `FULLGLOBE` becomes
`NULL`). **Exasol stores an empty string as `NULL`**: `NOT NULL` is therefore kept only on numeric, date,
timestamp, hashtype and uniqueidentifier columns (not on `datetimeoffset` under `TEMPORAL_OUT_OF_RANGE='NULL'`). **Identity columns** are migrated as plain columns carrying
their values (no `IDENTITY` in Exasol — inserts must supply the value), **computed columns** as plain columns with
their current values. `DEFAULT`s are migrated when Exasol can represent them with the same meaning (literals,
`getdate()`/`sysdatetime()` → `CURRENT_TIMESTAMP`, the UTC functions → the UTC time); the others are listed as
notes. Columns named `LEVEL`, `ROWNUM`, `ROWID`, `CONNECT_BY_ISLEAF` or `CONNECT_BY_ISCYCLE` get a trailing
underscore. The IMPORT **fails loudly rather than corrupting data** on a value > 2,000,000 characters (unless
`TRUNCATE_LONG_STRINGS=true`), a binary value > 1,000,000 bytes, a decimal value with more integer digits than its
`CAP` column holds (`decimal(p > 36, s)` keeps `36 - s` integer digits, e.g. `decimal(38,2) → DECIMAL(36,2)`; a
scale above 35 is rounded to 35), a `float` beyond ±1.7976e308, and a `datetimeoffset` outside
`0001-01-02 … 9999-12-30 UTC` under `TEMPORAL_OUT_OF_RANGE='FAIL'`. **Always excluded**: system databases (unless
`DB_FILTER` names them exactly), system schemas, Microsoft-shipped objects, external and temporary tables. Not
migrated (out of scope): indexes, `UNIQUE`/`CHECK` constraints, sequences, synonyms, rules,
functions/procedures/triggers, users/roles/permissions.

**Parallel import.** Leave `PARALLEL_STATEMENTS = 'AUTO'` - it is the recommended setting and needs no tuning: for
every table the script picks a number of parallel `STATEMENT` clauses close to the fastest one, from the size of the
table, the size of the Exasol cluster and the SQL Server processor count (tables below `PARALLEL_MIN_ROWS`, default
250,000 rows, are read with one STATEMENT; the exact rule is in the script header). Each STATEMENT reads its own part of
the table (exact 1:1): a partition, a key range of the clustered index or, for a heap or a columnstore table, its
share of the physical row locations - no primary key needed; heaps load up to about half as fast,
because every STATEMENT scans the whole table. A `PARALLEL` note names tables that get fewer STATEMENTs. **Do not write to the
source tables during the load**: every STATEMENT is a separate transaction. For a consistent copy migrate from a
database snapshot (`CREATE DATABASE … AS SNAPSHOT OF …`, then `DB_FILTER` = the snapshot name and `TARGET_SCHEMA` set;
not available on Azure SQL Database). If other applications work on the same source at the same time, it can be
helpful to set `PARALLEL_STATEMENTS` lower.

**Benchmark.** Exasol with 4 nodes (4 x AWS r8a.4xlarge, 64 vCPUs), SQL Server 2025 on one r8a.4xlarge (16 cores) in the
same AWS availability zone, one table with 10 columns and a clustered primary key:

| Table | `AUTO` | 1 STATEMENT | faster |
|---|---|---|---|
| 720 million rows (106 GB) | **2 min 37 s** (32 STATEMENTs) | about 61 min (extrapolated) | 23x |
| 72 million rows (10.6 GB) | **19.7 s** (32) | 6 min 6 s | 19x |
| 7.2 million rows | **5.4 s** (16) | 38.2 s | 7.1x |
| 720,000 rows | **2.4 s** (8) | 5.3 s | 2.2x |
| 250,000 rows | **1.9 s** (4) | 2.7 s | 1.4x |
| 72 million rows, heap (no clustered index) | **40.3 s** (16) | - | - |

A 100 GB table loads in less than 3 minutes instead of about an hour.

**Special tables.** Temporal history tables and ledger tables are migrated as plain tables (period columns in UTC,
hidden ledger columns included; a history table named after the source object id - `MSSQL_TemporalHistoryFor_<id>` -
is created anew after the source table was re-created, a note says so); graph tables as plain tables without the internal graph columns; memory-optimized
tables are read `WITH (SNAPSHOT)`; a table with a disabled clustered index is created empty. **Indexed views**
(`MIGRATE_INDEXED_VIEWS=true`) are migrated as tables with their stored rows — a snapshot; Exasol does not
maintain them. Row-level security and dynamic data masking filter or mask the migrated data for a connection
user without exemption / `UNMASK` (a note names the tables; `CHECK_MIGRATION` then reports DEVIATIONs for masked
columns, because SQL Server masks the source aggregates too). **Always Encrypted** columns are not migrated (a note
names them; the rest of the table is). Several databases with **different collations** can be migrated in one run.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the output computes standardized,
cross-database-comparable metrics on **both** SQL Server and Exasol (row count, per-column NULL and distinct
counts, numeric MIN/MAX/SUM, date/time MIN/MAX, datetimeoffset MIN/MAX in UTC, character length MIN/MAX, rounded
values) and inserts them into the summary table `"<schema>_MIG_CHK"` **in the script schema**
(`DATABASE_MIGRATION`), one row per metric with an **`OK` / `DEVIATION`** status; a table whose check did not
finish keeps an `INCOMPLETE` row. Re-running the output replaces the rows of the re-migrated tables only. Review
with `SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" IN ('INCOMPLETE', 'DEVIATION');`.
The check reads every source table again — once per group of up to 250 metrics, and the distinct count of each
column adds a scan of its own, so on wide tables it can take much longer than the IMPORT; non-persisted computed
columns are not compared, and under `TEMPORAL_OUT_OF_RANGE='NULL'` or `'CLAMP'` the changed `datetimeoffset` values are
not counted (the check compares the transported values). It needs `CREATE TABLE`, `INSERT` and `DELETE` on the script
schema for non-DBA users. The per-table `<table>_MIG_CHK` tables of the previous release are not removed — drop them
manually.

**Known limits.** Dates between 1582-10-05 and 1582-10-14 (Julian/Gregorian gap) arrive shifted by the JDBC
transfer. If a run stops at an error before the end, the session stays in `TIME_ZONE = 'UTC'` - the banner in the
output names the statement that restores the original zone. Under `DECIMAL_OVERFLOW='CAP'` a `decimal(38,37)` value
that rounds up to the next integer digit (`9.99…9`) fails like any value with too many integer digits (a `DECIMAL CAP`
note names the narrowed columns). Comments and `DEFAULT` texts are copied as they are; when they contain `?`, a colon
before a quote or a backslash before a quote, a client such as DbVisualizer may ask for parameter values when running
the output - disable its parameter substitution for that run. A STATEMENT of 131,072 bytes or more is rejected by Exasol (a `SIZE LIMIT` note names such very wide
tables); a table with more than 4,096 columns is not migrated. Exasol compares strings binary: keys that hold only
under a case-insensitive collation or trailing-blank padding may fail to enable, and a primary key with an empty
string value cannot be enabled (`''` is `NULL`). Filters: comma separated names or LIKE patterns, as in
`postgresql_to_exasol.sql` (`SCHEMA_FILTER` / `TABLE_FILTER`: `''`, `NULL` and `%` select all; `DB_FILTER` must not be
empty; a list of only commas is an error); `_` and `%` are always wildcards (`'sales_2024'` also matches
`salesX2024`), `[` and `]` are literal characters; case sensitivity follows the source collation.

**Privileges / visibility:** the source metadata and data are read **through the connection user**: grant
`VIEW DEFINITION` (otherwise defaults, view definitions and security policies are invisible, and tables the user may
not `SELECT` are missing — a note says so) and `SELECT` on the tables (a table without `SELECT` or with a
column-level `DENY` is skipped with a note; a database whose catalog the user may not read is skipped with a note).
On the Exasol side the user needs the system privilege `IMPORT`, the connection granted with `GRANT CONNECTION`
(`ACCESS ON CONNECTION` is not enough) and `CREATE SCHEMA` / `CREATE TABLE` for the target.

See the header of [sqlserver_to_exasol.sql](sqlserver_to_exasol.sql) for more information!


### Teradata

The [teradata_to_exasol.sql](teradata_to_exasol.sql) script generates the statements to migrate a Teradata
database (**Teradata Vantage 20**, backward compatible with earlier Teradata versions) to Exasol v8. It runs on
the **target** Exasol database, reads the **source** metadata through a JDBC connection and **returns** the
statements to recreate and load the source. It changes nothing itself — you review the output and run it, in the
order returned.

**Step by step**
* **Install** the script on the **target** database (run [teradata_to_exasol.sql](teradata_to_exasol.sql) once;
  it creates `DATABASE_MIGRATION.TERADATA_TO_EXASOL`).
* **Install the JDBC driver** in BucketFS: use the Teradata **`terajdbc`** driver, version **20.00.00.58 or
  higher** ([Maven](https://mvnrepository.com/artifact/com.teradata.jdbc/terajdbc)). See
  [Load data from Teradata](https://docs.exasol.com/db/latest/loading_data/connect_sources/teradata.htm) and the
  [Teradata → Exasol migration guide](https://docs.exasol.com/db/latest/migration_guides/teradata/teradata_exasol.htm).
* **Create a connection** on the target pointing at the source database. A ready-to-edit `CREATE CONNECTION`
  example and a connection test are at the bottom of the script. Use the JDBC URL parameter **`DBS_PORT=1025`**
  (the Teradata default) and **`CHARSET=UTF16`** (recommended for Unicode data; `CHARSET=UTF8` also works with
  this script because character columns are sized correctly); a default `DATABASE=` can also be set there.
* **Adapt the `EXECUTE SCRIPT` parameters** to your scenario and run it (a few seconds, depending on the number
  of tables).
* **Copy the result set** into another session and execute the statements **in the output order** (the
  CONSTRAINT STATE section, and — if enabled — the DATA VALIDATION section, run after the IMPORTs).

```sql
EXECUTE SCRIPT DATABASE_MIGRATION.TERADATA_TO_EXASOL(
    'TERADATA_JDBC',    -- CONNECTION_NAME: name of the JDBC connection created at the bottom of the script
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold ALL identifiers to UPPER so Exasol queries never need quotes (Teradata identifiers are case-insensitive, so nothing is lost); false => keep verbatim/quoted (preserves lower/MixedCase, but every query must quote them)
    '%',                -- SCHEMA_FILTER: source database(s)/schema(s): 'CORE', 'MART_%', '%' (all; system databases are always excluded)
    '%',                -- TABLE_FILTER: table(s)/view(s): 'H_EMPLOYEE', 'H_%', '%' (all)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source database name
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; PK/FK kept as metadata only - faster, order-independent imports, still used by BI tools), 'SET_AS_SOURCE' or 'FORCE_ENABLE' (all keys enabled = Exasol re-validates the data)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate Teradata comments as COMMENT ON; false => skip
    true,               -- GENERATE_VIEWS: true => emit source views as a commented manual-review section; false => skip
    true,               -- GENERATE_DISTRIBUTION_BY: true => map the Teradata Primary Index to an Exasol DISTRIBUTE BY; false => skip
    true,               -- GENERATE_PARTITION_BY: true => add a best-effort PARTITION BY from the Teradata partitioning column (single-column RANGE_N); complex PPI (CASE_N / multi-level / expression) is listed as a commented manual-review note; false => skip
    'BASE64',           -- BINARY_HANDLING: 'BASE64' (recommended; BYTE/VARBYTE/BLOB migrated losslessly as base64 text - Exasol has no general binary type) or 'SKIP' (load NULL)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; DECIMAL(36,s), import fails for values needing > 36 digits) or 'DOUBLE' (loads with ~15 significant digits)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => import fails on a value > 2,000,000 chars; true => cut such values to 2,000,000 chars and import
    'INTERVAL',         -- INTERVAL_HANDLING: 'INTERVAL' (recommended; native Exasol INTERVAL, computable) or 'VARCHAR' (interval as text)
    false               -- CHECK_MIGRATION: false (recommended default) => skip; true => also build per-table "<table>_MIG_CHK" metric tables and a "<schema>_MIG_CHK" summary that compares source vs. target (run after the IMPORTs)
);
```

This script generates, in this order:
* a prominent **`-- !!! UNSUPPORTED TYPE`** warning for any column the target cannot represent
* `CREATE SCHEMA` and `CREATE TABLE` — every data type mapped to a sensible Exasol type, plus `NOT NULL`,
  column `DEFAULT`s and the `PRIMARY KEY` (created disabled)
* `ALTER TABLE … ADD … FOREIGN KEY` (created disabled; composite keys supported; Teradata's unnamed foreign
  keys get a deterministic generated name; keys to tables outside the migration scope are skipped)
* with `GENERATE_DISTRIBUTION_BY`: `ALTER TABLE … DISTRIBUTE BY` from the Teradata Primary Index
* with `GENERATE_PARTITION_BY`: `ALTER TABLE … PARTITION BY` from the Teradata partitioning column (best-effort;
  complex PPI as a commented review note — see below)
* table & column `COMMENT`s (with `GENERATE_COMMENTS`)
* `IMPORT` of the data (typed transfer — differing source/target NLS does not affect the data)
* a **CONSTRAINT STATE** section to run after the IMPORTs (keys are created disabled for a fast,
  order-independent load; this section then sets them per `CONSTRAINT_STATE`)
* with `GENERATE_VIEWS`: the source views as a **commented** manual-review section (Teradata SQL is not
  auto-translated)
* with `CHECK_MIGRATION`: a **DATA VALIDATION** section (see below)

**Data types & limitations.** Most types map exactly. Integers map to `DECIMAL(p,0)`, `NUMBER/DECIMAL(p,s)` to
`DECIMAL(p,s)`, `FLOAT` to `DOUBLE`. Character columns are mapped to **`UTF8`** (lossless for Unicode/multibyte
data); `CHAR > 2000` becomes `VARCHAR`. `DATE` maps exactly; `TIMESTAMP(n)` keeps full fractional precision;
**`TIMESTAMP(n) WITH TIME ZONE → TIMESTAMP(n) WITH LOCAL TIME ZONE`** (stored as the correct UTC instant);
`TIME`/`TIME WITH TIME ZONE → VARCHAR` (lossless text, offset kept). **`INTERVAL`** maps to a native Exasol
`INTERVAL` (or `VARCHAR`, see `INTERVAL_HANDLING`). **`PERIOD(x)` becomes two columns** `x_BEGINNING` / `x_END`.
**`ST_GEOMETRY`/`MBR`/`MBB` → `GEOMETRY`** (WKT); `CLOB`/`JSON`/`XML`/`DATASET` → `VARCHAR`. **Distinct
user-defined types** are resolved to their base predefined type and migrated as that type (numeric → `DECIMAL`/
`DOUBLE`, character → `CHAR`/`VARCHAR`, `DATE` → `DATE`, `TIMESTAMP` → `TIMESTAMP`, byte → base64, …); only
**structured / array UDTs** (no single base type) are unsupported and flagged for manual review.
**Binary** (`BYTE`/`VARBYTE`/`BLOB`) is migrated **losslessly as base64 text** (`BINARY_HANDLING='BASE64'`; Exasol
has no general binary column type — the bytes are preserved and can be decoded downstream); values larger than
~48000 bytes exceed the Teradata transfer limit and are loaded as `NULL`. The IMPORT **fails loudly rather than
corrupting data** when a value needs more than 36 decimal digits (`DECIMAL_OVERFLOW='CAP'`) or exceeds 2,000,000
characters (unless `TRUNCATE_LONG_STRINGS=true`). **Always excluded** (so only real user data appears): all
Teradata **system databases** (`DBC`, `Sys*`, `TD_*`, `TDaaS_*`, `SYSLIB`, `SYSSPATIAL`, `val`, … — current as
of Vantage 20). Not migrated (out of scope): secondary/join/hash indexes, `UNIQUE`/`CHECK` constraints
(unsupported by Exasol), macros/procedures/functions, users/roles/rights. See the script header for the full
mapping table.

**Distribution & partitioning.** The Teradata **Primary Index** is mapped to an Exasol `DISTRIBUTE BY`
(`GENERATE_DISTRIBUTION_BY`). For partitioning (`GENERATE_PARTITION_BY`), a **single-column `RANGE_N`** partition
is mapped **best-effort** to an Exasol `PARTITION BY` on that column (Exasol partitions by column value, a
recommended pattern for e.g. a date column). Teradata partitioning that has no single-column Exasol equivalent —
`CASE_N`, multi-level, or an expression instead of a plain column — is emitted as a **commented manual-review
note** rather than applied, so nothing is silently mismapped.

**Migration check (`CHECK_MIGRATION=true`).** For every migrated table the script builds a `"<table>_MIG_CHK"`
table holding standardized, cross-database-comparable metrics (row count, per-column NULL counts, distinct
counts, numeric MIN/MAX/SUM, character length MIN/MAX) computed on **both** Teradata and Exasol, plus a
`DATABASE_MIGRATION."<schema>_MIG_CHK"` summary that lists every metric side by side with an **`OK` / `DEVIATION`**
status. Review deviations with
`SELECT * FROM DATABASE_MIGRATION."<schema>_MIG_CHK" WHERE "STATUS" = 'DEVIATION';`.

**Privileges/visibility:** the source metadata is read **through the connection's user**, so the script sees —
and generates statements for — only the objects that user may access. **To migrate everything, use a user with
sufficient privileges on the source (e.g. `DBC` or a user with the equivalent rights on `DBC.*V` views).**

See the header of [teradata_to_exasol.sql](teradata_to_exasol.sql) for more information!


### Vectorwise

See script [vectorwise_to_exasol.sql](vectorwise_to_exasol.sql)

### Vertica

See script [vertica_to_exasol.sql](vertica_to_exasol.sql)

## Post-load optimization

This folder contains scripts that can be used after having imported data from another database via the scripts above.
What they do:
- Optimize the column's datatypes to minimize storage space on disk
- Import primary keys from other databases

## Delta import

This folder contains a script that can be used if you want to import data on a regular basis.
What it does:
- Import only data that hasn't been imported yet by performing a delta import based on a given column (further explaination [inside the folder](delta_import))

## Long statements in SQL clients

All migration scripts return the generated statements as a result set, one statement per row. Some rows are long: the
`CREATE TABLE` of a wide table, or an `IMPORT` with many columns and several parallel `STATEMENT` clauses, can have tens
of thousands of characters. SQL clients may show, copy or export only the beginning of such a value (DbVisualizer, for
example, cuts text values after 1,000 characters by default - *Max Chars* under *Tools -> Tool Properties -> General /
Data Formats*). A cut statement fails when it is run.

So write the result to a file and run the file (in one session, in the order of the file):
* **DbVisualizer Pro** - run the `EXECUTE SCRIPT` inside an `@export` block. `Format="CSV"` is required: with a `.sql`
  file name alone, DbVisualizer writes `INSERT` statements. `@set maxrows -1` exports all rows.
  ```sql
  @set maxrows -1;
  @export on;
  @export set Filename="/path/to/migration.sql" Format="CSV" CsvIncludeColumnHeader="false" QuoteTextData="None" QuoteDuplicateEmbedded="false" ShowNullAs="" Encoding="UTF-8";
  EXECUTE SCRIPT DATABASE_MIGRATION.<script>(...);
  @export off;
  ```
* **Other clients** (DbVisualizer Free, DBeaver, DataGrip, ...) - raise the client's limit for long text values above
  the longest statement, then export the result to a text or CSV file without column header and without quotes. A
  single long statement can also be copied from the client's value viewer (DbVisualizer: double-click the cell).

Before running the file, check that nothing is cut - for example, that the longest `IMPORT` ends with `;`.
