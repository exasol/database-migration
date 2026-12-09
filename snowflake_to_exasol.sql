create schema if not exists database_migration;

/*
    snowflake_to_exasol.sql  -  generate the statements to migrate Snowflake databases to Exasol v8.

    Source: Snowflake (verified on Snowflake 10.42.104, Snowflake JDBC driver 4.4.1; target Exasol 2025.1.17). Result
    format of the JDBC connection: JDBC_QUERY_RESULT_FORMAT=ARROW (recommended, faster - the loads took 22-30 % less
    time in the tests) needs the Exasol database parameter -etlJdbcJavaEnv=--add-opens=java.base/java.nio=ALL-UNNAMED
    (once, with a database restart - see CONNECTION SETUP at the end; without it ARROW fails inside the Exasol JVM);
    JDBC_QUERY_RESULT_FORMAT=JSON works without any database change. Both formats deliver the same values. The
    connection must not set QUOTED_IDENTIFIERS_IGNORE_CASE=TRUE (the generator checks it).
    This script runs on the TARGET Exasol database, reads the SOURCE metadata through a JDBC connection and RETURNS the
    statements to recreate and load the source. It changes nothing itself - review the output and run it in the order
    returned, in ONE session (see TIME ZONE below), preferably with stop-on-error (EXAplus option -x; EXAplus continues
    after errors by default). In EXAplus run SET DEFINE OFF; first when the output contains the character & (a note says
    so), otherwise EXAplus treats &name as a substitution variable.

    Snowflake has three levels (database.schema.table), Exasol two (schema.table): FLATTEN_DB_TO_SCHEMA = false maps a
    Snowflake schema to an Exasol schema of the same name, true maps it to "<database>_<schema>" (for several databases
    at once). DB_FILTER selects databases among everything the connection role can see - including imported shares such
    as SNOWFLAKE_SAMPLE_DATA and personal databases; name the database(s) explicitly. The internal SNOWFLAKE application
    database and every INFORMATION_SCHEMA are never migrated. One database whose metadata cannot be read is skipped with a
    note, the others are migrated.

    OUTPUT (in this order): header and notes, CREATE SCHEMA, DROP TABLE IF EXISTS ... CASCADE CONSTRAINTS + CREATE TABLE,
    PRIMARY KEYs and FOREIGN KEYs (created DISABLED), COMMENTs, the TIME ZONE block, the IMPORTs, the CONSTRAINT STATE
    section (SET_AS_SOURCE / FORCE_ENABLE), the optional DATA VALIDATION (CHECK_MIGRATION), the restore of the session
    time zone, and the optional commented VIEW review section. Re-running the output replaces the target tables (DROP ...
    CASCADE CONSTRAINTS also drops foreign keys that OTHER Exasol tables hold on them - a FOREIGN KEYS DROPPED note lists
    them). TARGET_SCHEMA in double quotes is used verbatim (no upper-casing); at most 128 characters.

    TIME ZONE (important): TIMESTAMP_LTZ and TIMESTAMP_TZ are migrated as TIMESTAMP(n) WITH LOCAL TIME ZONE: the instant is
    kept exactly, the original offset of a TIMESTAMP_TZ value (+02:00 ...) is not. The values are transferred as UTC.
    Exasol interprets incoming values in the SESSION time zone, so the output switches the session to TIME_ZONE = 'UTC'
    before the IMPORTs and restores the original zone at the end. All timestamps are transferred as text
    'YYYY-MM-DD HH24:MI:SS.FF9' (the typed JDBC transfer shifts or rejects some values before 1582; the text transfer is
    exact for every year and was faster in a test), so the same block also sets NLS_TIMESTAMP_FORMAT to that format and
    restores it at the end. Run the ALTER SESSION statements and the IMPORTs in the SAME session. Afterwards every session
    sees the values in its own time zone. If the run stops at an error before the end, the session keeps these settings -
    the banner in the output names the ALTER SESSION statements that restore the original ones.
    Snowflake accepts years outside 1 .. 9999 (date arithmetic). The usable range is 0001-01-01 .. 9999-12-31 for DATE and
    TIMESTAMP_NTZ and 0001-01-02 .. 9999-12-30 UTC for TIMESTAMP_LTZ / TIMESTAMP_TZ (values on the outermost day cannot be
    displayed in every session time zone); TEMPORAL_OUT_OF_RANGE applies to values outside it: 'FAIL' (the IMPORT fails and
    names the column and the value - without the check a year 0 would silently arrive as year 1), 'NULL' (load NULL) or
    'CLAMP' (load the nearest value of the range).

    DATA TYPE MAPPING (by the INFORMATION_SCHEMA data type):
      NUMBER(p <= 36, s) -> DECIMAL(p,s); NUMBER(p > 36, s) (also INT / BIGINT = NUMBER(38,0)) -> DECIMAL_OVERFLOW:
      'CAP' -> DECIMAL(36, s), a scale above 35 is rounded to 35 (a DECIMAL CAP note names such columns), 'DOUBLE' or
      'VARCHAR' (lossless text); FLOAT -> DOUBLE (exact: every finite value arrives bit-exactly, see below); TEXT(n) ->
      VARCHAR(min(n, 2000000)) UTF8; BINARY(n) -> VARCHAR(2 x n) ASCII hex text (BINARY_HANDLING); BOOLEAN -> BOOLEAN;
      DATE -> DATE; TIME(n) -> VARCHAR(18) ('HH24:MI:SS.fffffffff', Exasol has no TIME type); TIMESTAMP_NTZ(n) ->
      TIMESTAMP(n); TIMESTAMP_LTZ(n) / TIMESTAMP_TZ(n) -> TIMESTAMP(n) WITH LOCAL TIME ZONE; VARIANT / OBJECT / ARRAY / MAP
      -> VARCHAR(2000000) JSON text (TO_JSON: compact, numbers of a VARIANT double keep about 16 significant digits, a
      string value keeps its JSON quotes); GEOGRAPHY / GEOMETRY -> VARCHAR(2000000) WKT text (ST_ASTEXT); VECTOR ->
      VARCHAR(2000000) JSON array text (VECTOR(FLOAT) elements arrive as the exact float32 values in decimal form, e.g.
      1.1 as 1.100000023841858e+00; VECTOR(INT) as integers); DECFLOAT -> VARCHAR(64) exact decimal text; FILE -> VARCHAR(2000000) JSON text of the
      file reference (stage, path, URL, content type, size, etag, last modified - not the file content); any other type ->
      VARCHAR(2000000) text via TO_VARCHAR (a CATCH-ALL TYPE note names FILE and such columns).
      FLOAT: the JSON result format sends a FLOAT with only about 10 significant digits, so the generator splits every
      FLOAT value on the Snowflake side into an integer mantissa and a power-of-two exponent and rebuilds the double in
      Exasol (INSERT ... SELECT FROM (IMPORT ...)) - bit-exact, with JSON and with ARROW (one code path for both
      formats). inf, -inf and NaN become NULL (Exasol has none), -0.0 becomes 0.
      NUMBER is read raw with NUMBER_FAST_RAW = true (fastest; a NUMBER value with scale 0 outside the 64-bit integer range
      |x| > 9,223,372,036,854,775,807 makes the IMPORT fail loudly with ETL-5402 "Cannot convert ... to type:long"; values
      with a scale above 0 are read exactly with all their digits) or as exact text for precision 19 .. 36 with
      NUMBER_FAST_RAW = false.
      Exasol stores an empty string as NULL: empty text and binary values become NULL. NOT NULL is therefore only kept on
      DECIMAL, BOOLEAN, DATE and TIMESTAMP targets - and not on date/time targets under TEMPORAL_OUT_OF_RANGE = 'NULL'.
      Identity / autoincrement columns are migrated as plain columns carrying their values (no IDENTITY in Exasol - inserts
      must supply the value). Columns named LEVEL, ROWNUM, ROWID, CONNECT_BY_ISLEAF or CONNECT_BY_ISCYCLE (not allowed as
      Exasol column names) get a trailing underscore. Columns with a collation (e.g. 'en-ci') are listed in a note - Exasol
      compares binary. DEFAULTs are migrated when Exasol can represent them with the same meaning (literals,
      CURRENT_DATE, CURRENT_TIMESTAMP / LOCALTIMESTAMP, SYSDATE as UTC time); others (sequences, UUID_STRING, ...) are listed
      as notes.
      Hard limits (the IMPORT fails loudly rather than corrupting data): a FLOAT value with |x| > 1.7976e308, a value > 2,000,000 characters (unless
      TRUNCATE_LONG_STRINGS = true), a binary value > 1,000,000 bytes (never truncated), a NUMBER value with more integer
      digits than its DECIMAL_OVERFLOW = 'CAP' column holds, a date/time value outside the range under
      TEMPORAL_OUT_OF_RANGE = 'FAIL'.

    PARALLEL IMPORT: a table with at least PARALLEL_MIN_ROWS rows (INFORMATION_SCHEMA.TABLES.ROW_COUNT; an unknown count
    counts as at least that) is read by several STATEMENT clauses, each reading a disjoint part (exact 1:1): a RANGE of the first
    column of the clustering key (when it is a plain column) or of a single-column primary key - type NUMBER with scale 0,
    DATE or TIMESTAMP_* - with borders from APPROX_PERCENTILE, so that every STATEMENT reads about the same number of rows
    and mainly its own micro-partitions; otherwise (no such column, borders that cannot be read, or a column whose values
    are so few or so unevenly spread that one range would hold a large part of the rows) one HASH(*) bucket of the table,
    for which every STATEMENT scans the whole table. Equal borders (few distinct values) give fewer STATEMENTs.
    AUTO = per table ceil(sqrt(rows / 25000)) STATEMENTs, at least 2, at most half the vCPUs of the Exasol cluster (VCPU/2,
    4..64; 8 without rounding to the nodes when EXA_STATISTICS.EXA_SYSTEM_EVENTS is not readable), at most 8 per Exasol
    node and at most max(8, ceil(rows / 15,000,000)) - more STATEMENTs pay off only for large tables (measured on a 4-node
    Exasol cluster; on clusters with more than 8 nodes AUTO may use fewer STATEMENTs than nodes - set PARALLEL_STATEMENTS
    to a multiple of the node count for large tables). A table with an unknown row count and a HASH split get at most 8 -
    every HASH STATEMENT reads the whole table. A result of at least the Exasol node count is then rounded to the nearest
    multiple of it (ties up) within these limits. E.g. 4 nodes, 64 vCPUs: 250,000 rows -> 4, 1,000,000 -> 8,
    72,000,000 -> 8, 250,000,000 -> 16, 720,000,000 -> 32 (HASH: 8); 1 node, 64 vCPUs: 720,000,000 -> 8; 5 nodes,
    160 vCPUs: 720,000,000 -> 40 (HASH: 5). A fixed number uses that many STATEMENTs for every table with at least
    PARALLEL_MIN_ROWS rows, as given, also for a HASH split (fewer when a very wide table would exceed one output row - a
    PARALLEL note names it). Tables with 0 or 1
    rows are always read with one STATEMENT. Hybrid tables are always read with one STATEMENT. Each STATEMENT is a separate
    Snowflake query - the source tables must not be written during the load (a changed row can move between buckets).
    Each STATEMENT runs its own JDBC driver process on an Exasol node - about 1.5-2 CPU cores and the Java memory set by
    etlJdbcJavaEnv (-Xmx); every STATEMENT is a separate Snowflake query (a HASH STATEMENT reads the whole table). AUTO
    assumes that the warehouse may be used fully during the load: for a shared warehouse, or one with a lowered
    MAX_CONCURRENCY_LEVEL or a STATEMENT_QUEUED_TIMEOUT_IN_SECONDS, set PARALLEL_STATEMENTS explicitly lower (at most that
    concurrency) and try it on a medium-sized table first. On large Exasol clusters one IMPORT can run more Snowflake
    queries at once than the warehouse MAX_CONCURRENCY_LEVEL (default 8): queries then queue, and a multi-cluster
    warehouse may start another cluster.

    CONSTRAINTS: Snowflake primary and foreign keys are informational (not enforced, except on hybrid tables); they are
    read with SHOW PRIMARY KEYS / SHOW IMPORTED KEYS and always created DISABLED (the primary key is named <TABLE>_PK,
    foreign keys keep their Snowflake names - upper-cased with IDENTIFIER_CASE_INSENSITIVE = true, with a suffix when the name
    is not unique in the target schema); a final CONSTRAINT STATE section enables them according to
    CONSTRAINT_STATE (SET_AS_SOURCE enables only the keys of hybrid tables). A foreign key is migrated when its parent
    table is migrated and it references the parent primary key; the child column type is widened to the parent type when
    that is lossless. UNIQUE / NOT NULL-only constraints beyond the column definitions are not migrated.

    TABLE KINDS AND POLICIES (listed as notes): transient and Iceberg tables are migrated as tables; dynamic tables are
    migrated as tables with their current content (the refresh is not migrated, the definition is listed at the end of the
    output - also with GENERATE_VIEWS = false, like the definitions of migrated materialized views); materialized views are only listed (MIGRATE_MATERIALIZED_VIEWS = true copies their content as tables);
    external tables and event tables are not migrated; secure views of another owner are listed without definition.
    Row access policies filter and masking policies mask the migrated data for the connection role - a ROW ACCESS POLICY
    / MASKING POLICY warning names every affected table / column (also for policies stored in other databases), and
    CHECK_MIGRATION shows filtered rows as a ROW_CNT_CATALOG DEVIATION. Not migrated: views (only listed), sequences,
    stages, streams, tasks, pipes, functions / procedures, tags, users, roles and grants.

    MIGRATION ROLE (recommended): run the migration with a dedicated migration role (the role of the connection user)
    that (1) can read every object to migrate - USAGE on the warehouse, the databases and the schemas, SELECT on the
    tables, views and materialized views (a table without SELECT is not visible in INFORMATION_SCHEMA and is missing from
    the output), and the privileges to read the policy references of the tables (POLICY_REFERENCES - Snowflake requires
    APPLY or OWNERSHIP on the policies or the account-level APPLY ... POLICY privileges, see its documentation; otherwise a
    POLICIES NOT CHECKED warning) - and (2) is EXEMPTED by every row access and masking policy. In Snowflake even
    ACCOUNTADMIN is subject to these policies unless the policy body exempts the role (verified: ACCOUNTADMIN saw 2 of 4
    rows and masked values), so an "admin user" alone is not enough: the policy owner must exempt the migration role in
    the policies (or detach the policies for the duration of the migration). The output lists every affected table and
    column (ROW ACCESS POLICY / MASKING POLICY warnings), and CHECK_MIGRATION shows filtered rows as ROW_CNT_CATALOG
    DEVIATION; masked values are not detectable by the check (Snowflake masks the source metrics too).

    PRIVILEGES: besides the migration role above, the keys are read with SHOW PRIMARY / IMPORTED / UNIQUE KEYS (keys of
    tables the role cannot see are missing). On the Exasol side, the user running the generator and
    the output needs the system privilege IMPORT and the connection granted with GRANT CONNECTION (ACCESS ON CONNECTION
    is not enough), CREATE SCHEMA / CREATE TABLE for the target, and for CHECK_MIGRATION the right to create tables in
    the script schema.

    KNOWN LIMITS: DATE and TIMESTAMP values keep their day labels for every year 0001 .. 9999 (Exasol, like the JDBC
    transfer, uses the Julian calendar before 1582-10-15, Snowflake the proleptic Gregorian one - the label, e.g.
    1500-03-01, is kept), except the 10 Gregorian days 1582-10-05 .. 1582-10-14 that do not exist in Exasol: such DATE
    values arrive 10 days later, such timestamps as 1582-10-15 with their time of day; CHECK_MIGRATION compares only
    MIN / MAX of date/time columns and does not see such interior changes; Exasol DOUBLE accepts |x| <= 1.7976e308 only - a FLOAT (or DECIMAL_OVERFLOW = 'DOUBLE') value between that and
    1.7976931348623157e308 makes the IMPORT fail loudly; subnormal values (down to 5e-324) arrive exactly; a binary value holds at most 1,000,000 bytes; '' is NULL in Exasol (a primary key
    with an empty string cannot be enabled); TIMESTAMP_TZ values lose their original offset; VARIANT doubles arrive as
    JSON numbers with about 16 significant digits; a STATEMENT of 131,072 bytes or more is rejected by Exasol (a SIZE
    LIMIT note names such very wide tables, the IMPORT then fails loudly); the exact FLOAT path needs about 245 bytes plus
    the length of the column name per FLOAT column, i.e. at most about 440 FLOAT columns with 30-character names per
    table (verified: 400 such columns = 109,123 bytes, loaded bit-exactly). Filters: comma separated names or LIKE patterns (SCHEMA_FILTER and
    TABLE_FILTER: '', NULL and '%' select all; DB_FILTER must not be empty); _ and % are always wildcards; Snowflake
    compares names case-sensitively and stores unquoted names in upper case ('sales' does not match SALES).
    CHECK_MIGRATION reads every source table again - once per group of up to 250 metrics - and costs warehouse time. It
    compares the transported values: under TEMPORAL_OUT_OF_RANGE = 'NULL' or 'CLAMP' the changed values are not counted,
    masked values are masked on both sides (not detected); a row access policy shows as ROW_CNT_CATALOG DEVIATION. The
    per-table <table>_MIG_CHK tables of the previous release in the target schemas are not removed.
    Comments and DEFAULT texts are copied from the source as they are: when they contain a question mark, a colon before a
    quote or a backslash before a quote, a client such as DbVisualizer may ask for parameter values when running the
    output - disable its parameter / variable substitution for that run.
*/
--/
create or replace script database_migration.SNOWFLAKE_TO_EXASOL(
  CONNECTION_NAME               -- name of the JDBC connection inside Exasol, e.g. SNOWFLAKE_JDBC
  ,IDENTIFIER_CASE_INSENSITIVE  -- true (recommended) => fold all identifiers to UPPER case; false => keep them as in Snowflake
  ,DB_FILTER                    -- Snowflake database(s): a name or LIKE pattern, or a comma list of them, e.g. 'SALES', 'DB1, DB2', 'DWH%' ('%' = every database the role can see, incl. shares)
  ,SCHEMA_FILTER                -- schema(s): names or LIKE patterns, comma separated, '%' = all (INFORMATION_SCHEMA is always excluded)
  ,TABLE_FILTER                 -- table(s): names or LIKE patterns, comma separated, '%' = all
  ,TARGET_SCHEMA                -- target schema on Exasol; '' = use the source schema name (see FLATTEN_DB_TO_SCHEMA)
  ,FLATTEN_DB_TO_SCHEMA         -- false (recommended) => "schema"."table"; true => "database_schema"."table" (several databases at once)
  ,PARALLEL_STATEMENTS          -- 'AUTO' (recommended: per table ceil(sqrt(rows / 25000)), 2..VCPU/2 (4..64), at most 8 per Exasol node and at most max(8, ceil(rows / 15000000)), a HASH split at most 8, then, from the node count on, the nearest multiple of the Exasol nodes within these limits), a number >= 1 (no per-table sizing), or 1 = one STATEMENT per table
  ,PARALLEL_MIN_ROWS            -- tables with fewer rows are read with one STATEMENT (default 250000); 0 = split every table
  ,CONSTRAINT_STATE             -- 'FORCE_DISABLE' (recommended), 'SET_AS_SOURCE' or 'FORCE_ENABLE'
  ,GENERATE_COMMENTS            -- true/false: migrate the comments of schemas, tables and columns
  ,GENERATE_VIEWS               -- true/false: list the source views as a commented manual-review section
  ,MIGRATE_MATERIALIZED_VIEWS   -- false (default) => materialized views are only listed for review; true => migrate their rows as tables
  ,DECIMAL_OVERFLOW             -- 'CAP' (recommended), 'DOUBLE' or 'VARCHAR' for NUMBER with precision > 36
  ,NUMBER_FAST_RAW              -- true (recommended, fastest) => read NUMBER raw (a scale-0 value outside the 64-bit integer range fails loudly); false => exact text for precision > 18
  ,BINARY_HANDLING              -- 'HEX' (recommended; BINARY as hex text) or 'SKIP' (binary columns are not migrated)
  ,TRUNCATE_LONG_STRINGS        -- false (recommended): a value > 2,000,000 characters makes the IMPORT fail; true: cut it to 2,000,000 characters
  ,TEMPORAL_OUT_OF_RANGE        -- 'FAIL' (recommended), 'NULL' or 'CLAMP' for date/time values outside the Exasol range
  ,CHECK_MIGRATION              -- true/false: also generate a source-vs-target data validation (run after the IMPORTs)
) RETURNS TABLE
AS

-------------------------------------------------------------------------------------------------------------
-- helpers
-------------------------------------------------------------------------------------------------------------
local NL = string.char(10)
local CR = string.char(13)
local SQ = string.char(39)          -- single quote
local DQ = string.char(34)          -- double quote
local BSL = string.char(92)         -- backslash

local function fail(msg) error('SNOWFLAKE_TO_EXASOL: ' .. msg) end
local function isnull(v) return v == nil or v == null end
local function str(v) if isnull(v) then return nil end return tostring(v) end
local function int(v) if isnull(v) then return nil end return math.floor(tonumber(v)) end
local function istr(n) return string.format('%d', math.floor(n)) end
local function trim(s) return (s:gsub('^%s+', ''):gsub('%s+$', '')) end
local function sl(s) return SQ .. (s:gsub(SQ, SQ .. SQ)) .. SQ end                 -- Exasol string literal
local function ssl(s) return SQ .. (s:gsub(BSL, BSL .. BSL):gsub(SQ, SQ .. SQ)) .. SQ end   -- Snowflake string literal (backslash is an escape there)
local function qi(s) return DQ .. (s:gsub(DQ, DQ .. DQ)) .. DQ end                 -- Exasol quoted identifier
local qs = qi                                                                      -- Snowflake quoted identifier (same rule)
local function oneline(s) return (s:gsub('%c', ' ')) end                           -- names inside comment rows
local UTF8_CONT = '[' .. string.char(128) .. '-' .. string.char(191) .. ']'
local function ulen(s) return #s - select(2, s:gsub(UTF8_CONT, '')) end            -- length in characters (UTF-8)
local function usub(s, n)                                                          -- first n characters (UTF-8)
	local count = 0
	for i = 1, #s do
		local b = s:byte(i)
		if b < 128 or b >= 192 then
			count = count + 1
			if count > n then return s:sub(1, i - 1) end
		end
	end
	return s
end
local C0 = '[' .. string.char(0) .. '-' .. string.char(8) .. string.char(11, 12) .. string.char(14) .. '-' .. string.char(31) .. string.char(127) .. ']'
local function cmt(s)                                                              -- multi-line text as comment lines
	s = s:gsub(C0, ' ')                                                            -- other control characters break EXAplus file mode
	s = s:gsub(CR .. NL, NL):gsub(CR, NL)
	return (s:gsub(NL, NL .. '-- '))
end
local function qname(...)                                                          -- "db"."schema"."table" for comment rows
	local p = {}
	for _, x in ipairs({...}) do p[#p + 1] = qi(oneline(x)) end
	return table.concat(p, '.')
end
local function errtext(e)                                                          -- one line of an error message
	local okm, m = pcall(function() return e.error_message end)               -- pquery errors are userdata
	if not okm or isnull(m) then m = tostring(e) end
	m = oneline(tostring(m)):gsub('%s+', ' ')
	m = m:gsub(' %(Session%:.*$', '')
	if ulen(m) > 300 then m = usub(m, 300) .. ' ...' end
	return m
end

-------------------------------------------------------------------------------------------------------------
-- parameter validation (invalid values fail loudly)
-------------------------------------------------------------------------------------------------------------
local function p_bool(v, name, default)
	if isnull(v) then return default end
	if type(v) == 'boolean' then return v end
	if type(v) == 'string' then
		local u = trim(v):upper()
		if u == '' then return default end
		if u == 'TRUE' then return true end
		if u == 'FALSE' then return false end
	end
	fail('invalid value ' .. tostring(v) .. ' for ' .. name .. ' - valid: true, false')
end
local function p_opt(v, name, valid)
	if isnull(v) then return valid[1] end
	local u = trim(tostring(v)):upper()
	if u == '' then return valid[1] end
	for _, x in ipairs(valid) do if u == x then return u end end
	fail('invalid value ' .. tostring(v) .. ' for ' .. name .. ' - valid: ' .. table.concat(valid, ', '))
end
-- whole numbers only (no '0x10', '1e1'), at most 2,147,483,647
local function p_int(v)
	local n
	if type(v) == 'string' then
		local t = trim(v)
		if not (t:match('^%d+$') or t:match('^%d+%.0*$')) then return nil end
		n = tonumber(t)
	else
		n = tonumber(v)
	end
	if n == nil or n ~= math.floor(n) or n > 2147483647 then return nil end
	return n
end

local CONN = str(CONNECTION_NAME)
if CONN == nil or trim(CONN) == '' then fail('invalid value (empty) for CONNECTION_NAME - valid: the name of an existing JDBC connection') end
CONN = trim(CONN)
if not (CONN:match('^[%a_][%w_]*$') or (CONN:match('^' .. DQ .. '[^' .. DQ .. ']+' .. DQ .. '$'))) then
	fail('invalid value ' .. CONN .. ' for CONNECTION_NAME - valid: the name of an existing CONNECTION object (an identifier, not a JDBC URL)')
end
if type(CONNECTION_NAME) ~= 'string' then fail('invalid value ' .. CONN .. ' for CONNECTION_NAME - valid: the name of an existing CONNECTION object (an identifier, not a JDBC URL)') end
if not CONN:match('^' .. DQ) and query('select count(*) from EXA_SQL_KEYWORDS where RESERVED and KEYWORD = upper(' .. sl(CONN) .. ')')[1][1] > 0 then
	fail('invalid value ' .. CONN .. ' for CONNECTION_NAME - a reserved word must be given in the quoted form ' .. DQ .. CONN:upper() .. DQ)
end
local ICI      = p_bool(IDENTIFIER_CASE_INSENSITIVE, 'IDENTIFIER_CASE_INSENSITIVE', true)
local DBF      = str(DB_FILTER)
if DBF == nil or trim(DBF) == '' then fail('invalid value (empty) for DB_FILTER - valid: a database name or LIKE pattern, or a comma list of them') end
local SF       = str(SCHEMA_FILTER);  if SF == nil or trim(SF) == '' then SF = '%' end
local TF       = str(TABLE_FILTER);   if TF == nil or trim(TF) == '' then TF = '%' end
local TGT      = str(TARGET_SCHEMA);  if TGT ~= nil then TGT = trim(TGT); if TGT == '' then TGT = nil end end
local TGT_Q    = false
if TGT and #TGT >= 2 and TGT:sub(1, 1) == DQ and TGT:sub(-1) == DQ then
	local inner = TGT:sub(2, -2)
	if inner == '' or inner:gsub(DQ .. DQ, ''):find(DQ, 1, true) then fail('invalid value ' .. TGT .. ' for TARGET_SCHEMA - valid: a name, or a quoted name with doubled inner double quotes') end
	TGT = inner:gsub(DQ .. DQ, DQ); TGT_Q = true
end
if TGT and not TGT_Q and (TGT:find(DQ, 1, true) or TGT:find('[%s%c;,%.%(%)' .. SQ .. ']')) then
	fail('invalid value ' .. TGT .. ' for TARGET_SCHEMA - valid: a name, or a quoted name with doubled inner double quotes')
end
if TGT and ulen(TGT) > 128 then fail('invalid value ' .. TGT .. ' for TARGET_SCHEMA - valid: at most 128 characters') end
local FLAT     = p_bool(FLATTEN_DB_TO_SCHEMA, 'FLATTEN_DB_TO_SCHEMA', false)
local TGT_UP   = TGT and (TGT_Q and TGT or query('select upper(' .. sl(TGT) .. ') from sys.dual')[1][1]) or nil
local CSTATE   = p_opt(CONSTRAINT_STATE, 'CONSTRAINT_STATE', {'FORCE_DISABLE', 'SET_AS_SOURCE', 'FORCE_ENABLE'})
local G_COMM   = p_bool(GENERATE_COMMENTS, 'GENERATE_COMMENTS', true)
local G_VIEWS  = p_bool(GENERATE_VIEWS, 'GENERATE_VIEWS', true)
local G_MV     = p_bool(MIGRATE_MATERIALIZED_VIEWS, 'MIGRATE_MATERIALIZED_VIEWS', false)
local DECOF    = p_opt(DECIMAL_OVERFLOW, 'DECIMAL_OVERFLOW', {'CAP', 'DOUBLE', 'VARCHAR'})
local FAST     = p_bool(NUMBER_FAST_RAW, 'NUMBER_FAST_RAW', true)
local BINMODE  = p_opt(BINARY_HANDLING, 'BINARY_HANDLING', {'HEX', 'SKIP'})
local TRUNC    = p_bool(TRUNCATE_LONG_STRINGS, 'TRUNCATE_LONG_STRINGS', false)
local OORMODE  = p_opt(TEMPORAL_OUT_OF_RANGE, 'TEMPORAL_OUT_OF_RANGE', {'FAIL', 'NULL', 'CLAMP'})
local G_CHECK  = p_bool(CHECK_MIGRATION, 'CHECK_MIGRATION', false)
local PS_AUTO, PS_FIX = false, 1
do
	local v = PARALLEL_STATEMENTS
	if isnull(v) or (type(v) == 'string' and (trim(v) == '' or trim(v):upper() == 'AUTO')) then
		PS_AUTO = true
	else
		local n = p_int(v)
		if n == nil or n < 1 then fail('invalid value ' .. tostring(v) .. ' for PARALLEL_STATEMENTS - valid: AUTO or an integer from 1 to 2147483647') end
		PS_FIX = math.floor(n)
	end
end
local PMIN = 250000
do
	local v = PARALLEL_MIN_ROWS
	if not (isnull(v) or (type(v) == 'string' and trim(v) == '')) then
		local n = p_int(v)
		if n == nil or n < 0 then fail('invalid value ' .. tostring(v) .. ' for PARALLEL_MIN_ROWS - valid: an integer from 0 to 2147483647') end
		PMIN = math.floor(n)
	end
end

-- AUTO sizing per table (measured on a 4-node Exasol cluster: more STATEMENTs pay off only for large tables)
local AUTO_MIN_LIMIT = 8                -- every table may get up to 8 STATEMENTs
local AUTO_ROWS_PER_STMT = 15000000     -- larger tables: up to one STATEMENT per 15,000,000 rows
local AUTO_HASH_LIMIT = 8               -- a HASH split: at most 8 (every HASH STATEMENT reads the whole table); nil = like RANGE
local AUTO_MAX_PER_NODE = 8             -- at most 8 STATEMENTs per Exasol node (the most measured)
-- the AUTO_MAX_PER_NODE x NODES term binds in the HASH limit and in the unknown-row limit only when AUTO_HASH_LIMIT /
-- AUTO_MIN_LIMIT are larger than AUTO_MAX_PER_NODE (with 8 / 8 / 8 it binds only in the row-based limit, from 2 nodes on)

-- filter lists: comma separated; an element with % or _ is a LIKE pattern, else an exact name (case-sensitive, as in
-- Snowflake). lit = ssl for a filter inside a Snowflake query, sl for a filter on imported rows in Exasol
local function filter_elems(f)
	local out = {}
	for e in (f .. ','):gmatch('([^,]*),') do
		e = trim(e)
		if e ~= '' then out[#out + 1] = e end
	end
	return out
end
local function is_pattern(e) return e:find('[%%_]') ~= nil end
local function filt(f, col, lit)
	local parts = {}
	for _, e in ipairs(filter_elems(f)) do
		if is_pattern(e) then
			parts[#parts + 1] = col .. ' like ' .. lit((e:gsub('%^', '^^'))) .. ' escape ' .. sl('^')
		else
			parts[#parts + 1] = col .. ' = ' .. lit(e)
		end
	end
	if #parts == 0 then return '1 = 1' end
	return '(' .. table.concat(parts, ' or ') .. ')'
end
if #filter_elems(SF) == 0 then fail('invalid value ' .. SF .. ' for SCHEMA_FILTER - valid: names or LIKE patterns, comma separated (% = all)') end
if #filter_elems(TF) == 0 then fail('invalid value ' .. TF .. ' for TABLE_FILTER - valid: names or LIKE patterns, comma separated (% = all)') end
if #filter_elems(DBF) == 0 then fail('invalid value ' .. DBF .. ' for DB_FILTER - valid: a database name or LIKE pattern, or a comma list of them') end
if #filt(SF, 'x', ssl) + #filt(TF, 'x', ssl) > 40000 then fail('SCHEMA_FILTER / TABLE_FILTER too long (at most 40,000 bytes because the filters are repeated inside the metadata queries) - use LIKE patterns or several runs') end
local function sch_w(col, sch) if sch then return col .. ' = ' .. ssl(sch) end return filt(SF, col, ssl) end
local function tab_w(col) return filt(TF, col, ssl) end

-------------------------------------------------------------------------------------------------------------
-- remote (Snowflake) access
-------------------------------------------------------------------------------------------------------------
local function rsql(sfq, exa_select, exa_where)
	return 'select ' .. (exa_select or 't.*') .. ' from (import from jdbc at ' .. CONN .. ' statement ' .. sl(sfq) .. ') t' .. (exa_where and (' where ' .. exa_where) or '')
end
local function remote(sfq, exa_select, exa_where) return query(rsql(sfq, exa_select, exa_where)) end
local function premote(sfq, exa_select, exa_where) return pquery(rsql(sfq, exa_select, exa_where)) end
-- with explicit column types (IMPORT INTO (...)): SHOW ... ->> select ... results cannot be described by the driver
local function premote_t(sfq, coldefs, exa_select, exa_where)
	return pquery('select ' .. (exa_select or 't.*') .. ' from (import into (' .. coldefs .. ') from jdbc at ' .. CONN .. ' statement ' .. sl(sfq) .. ') t' .. (exa_where and (' where ' .. exa_where) or ''))
end
local NAMECOL = ' VARCHAR(1024) UTF8'

-- source environment, QUOTED_IDENTIFIERS_IGNORE_CASE and databases in ONE remote call (pipe operator ->>;
-- every IMPORT opens a new Snowflake session, about 4 s each); $1 is the result of the last statement before the select
local VER, ACCOUNT, REGION, ROLE, WH, QIIC
local DBROWS = nil
local ENV_ERR = nil                     -- set when the combined call failed (SOURCE ENVIRONMENT note)
local function c_defs(n, k) local d = {k and 'K VARCHAR(1) UTF8' or nil}; for j = 1, n do d[#d + 1] = 'C' .. istr(j) .. ' VARCHAR(2000000) UTF8' end return table.concat(d, ', ') end
local DBW = filt(DBF, 't.C1', sl) .. ' and (t.C2 is null or t.C2 not in (' .. sl('APPLICATION') .. ', ' .. sl('APPLICATION PACKAGE') .. '))'
do
	local ok, r = premote_t('show parameters like ' .. ssl('QUOTED_IDENTIFIERS_IGNORE_CASE') .. ' in session ->> show databases ->> ' ..
		'select ' .. ssl('E') .. ' as K, current_version()::varchar as C1, current_account()::varchar as C2, current_region()::varchar as C3, current_role()::varchar as C4, ' ..
		'current_warehouse()::varchar as C5, (select max("value")::varchar from $2) as C6 ' ..
		'union all select ' .. ssl('D') .. ', "name"::varchar, "kind"::varchar, null, null, null, null from $1', c_defs(6, true), nil, 't.K = ' .. sl('E') .. ' or (' .. DBW .. ')')
	if ok then
		DBROWS = {}
		for i = 1, #r do
			if r[i][1] == 'E' then
				VER, ACCOUNT, REGION, ROLE, WH, QIIC = str(r[i][2]), str(r[i][3]), str(r[i][4]), str(r[i][5]), str(r[i][6]), str(r[i][7])
			else
				DBROWS[#DBROWS + 1] = {r[i][2], r[i][3]}
			end
		end
	else
		-- fallback with separate calls
		ENV_ERR = errtext(r)
		local oke, env = premote('select current_version() as V, current_account() as A, current_region() as R, current_role() as RL, current_warehouse() as W')
		if not oke then fail('CONNECTION_NAME ' .. CONN .. ' is not usable (missing, not granted with GRANT CONNECTION, or the Snowflake login fails) - ' .. errtext(env)) end
		VER, ACCOUNT, REGION, ROLE, WH = str(env[1][1]), str(env[1][2]), str(env[1][3]), str(env[1][4]), str(env[1][5])
		local okq, q = premote('show parameters like ' .. ssl('QUOTED_IDENTIFIERS_IGNORE_CASE') .. ' in session', 't."value"')
		if not okq then fail('cannot read QUOTED_IDENTIFIERS_IGNORE_CASE of the Snowflake session - ' .. errtext(q)) end
		if #q >= 1 then QIIC = str(q[1][1]) end
	end
	if QIIC and trim(QIIC):upper() == 'TRUE' then
		fail('the Snowflake session has QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE - quoted lower-case names would resolve to other objects; add &QUOTED_IDENTIFIERS_IGNORE_CASE=false to the JDBC URL of the connection')
	end
end
-- Exasol environment
local SCRIPT_SCHEMA = exa.meta.script_schema
local SESSION_TZ = query('select sessiontimezone from sys.dual')[1][1]
local SESSION_TSF = query('select session_value from exa_parameters where parameter_name = ' .. sl('NLS_TIMESTAMP_FORMAT'))[1][1]
local NODES, VCPU = nil, nil
do
	local ok, r = pquery([[select NODES, VCPU from EXA_STATISTICS.EXA_SYSTEM_EVENTS where EVENT_TYPE = 'STARTUP' order by MEASURE_TIME desc limit 1]])
	if ok and #r == 1 and not isnull(r[1][1]) and not isnull(r[1][2]) then NODES = int(r[1][1]); VCPU = int(r[1][2]) end
end
local RESERVED = {}
do
	local r = query([[select upper(KEYWORD) from EXA_SQL_KEYWORDS where RESERVED]])
	for i = 1, #r do RESERVED[r[i][1]] = true end
end
local FORBIDDEN_COL = {LEVEL = true, ROWNUM = true, ROWID = true, CONNECT_BY_ISLEAF = true, CONNECT_BY_ISCYCLE = true}

-- resolve PARALLEL_STATEMENTS
local PS, PS_NOTE
if PS_AUTO then
	-- the rule of postgresql_to_exasol.sql: PS = upper bound per call, half the vCPUs of the Exasol cluster, 4..64; the
	-- STATEMENTs per table follow from its row count (want_n: at most max(AUTO_MIN_LIMIT, ceil(rows / AUTO_ROWS_PER_STMT)) and
	-- AUTO_MAX_PER_NODE x NODES); PS_NOTE is completed below, after the limit functions (auto_limits)
	if VCPU and NODES and NODES > 0 then
		PS = math.max(4, math.min(64, math.floor(VCPU / 2)))
	else
		PS = 8
	end
else
	PS = PS_FIX
	PS_NOTE = 'fixed -> ' .. istr(PS)
end

-------------------------------------------------------------------------------------------------------------
-- output collection
-------------------------------------------------------------------------------------------------------------
local OUT = {}
local function add(s) OUT[#OUT + 1] = {s} end
local NOTES = {}
local function note(topic, text, warn)
	NOTES[#NOTES + 1] = (warn and '-- !!! ' or '-- NOTE ') .. topic .. ': ' .. cmt(text)
end
local function exa_id(raw, up) if ICI then return up else return raw end end
if ENV_ERR then note('SOURCE ENVIRONMENT', 'the combined metadata call failed (' .. ENV_ERR .. ') - read with separate calls (slower, same result)', false) end

-------------------------------------------------------------------------------------------------------------
-- databases (SHOW DATABASES: no current database needed; the SNOWFLAKE application database is never migrated)
-------------------------------------------------------------------------------------------------------------
local DBS = {}
do
	local r = DBROWS
	if not r then
		local ok, x = premote_t('show databases ->> select "name"::varchar as C1, "kind"::varchar as C2 from $1', c_defs(2), nil, DBW)
		if not ok then fail('cannot read SHOW DATABASES (the pipe operator ->> is required): ' .. errtext(x)) end
		r = x
	end
	local seen = {}
	for i = 1, #r do
		if not seen[r[i][1]] then seen[r[i][1]] = true; DBS[#DBS + 1] = {name = r[i][1], kind = str(r[i][2])} end
	end
	table.sort(DBS, function(a, b) return a.name < b.name end)
	if #DBS == 0 then fail('no Snowflake database matched DB_FILTER = ' .. DBF .. ' (Snowflake stores unquoted names in upper case; the matching is case-sensitive)') end
end
-- the SHOW results of one database in ONE remote call (pipe operator); a failing chain falls back to one call per SHOW
local SHOWDEF = {
	{'P', 'show primary keys', {'database_name', 'schema_name', 'table_name', 'column_name', 'key_sequence', 'constraint_name'}},
	{'F', 'show imported keys', {'fk_database_name', 'fk_schema_name', 'fk_table_name', 'fk_name', 'fk_column_name', 'pk_database_name', 'pk_schema_name', 'pk_table_name', 'pk_column_name', 'key_sequence'}},
	{'U', 'show unique keys', {'schema_name', 'table_name', 'constraint_name', 'column_name'}},
	{'V', 'show materialized views', {'schema_name', 'name', 'text', 'is_secure'}},
	{'D', 'show dynamic tables', {'schema_name', 'name', 'text'}},
}
local SHOWS = {}
local function show_rows(db, kind)
	-- returns ok, rows (columns in the order of SHOWDEF) or false, error
	if SHOWS[db] == nil then
		local stmts, sels = {}, {}
		for i, d in ipairs(SHOWDEF) do
			stmts[i] = d[2] .. ' in database ' .. qs(db)
			local cols = {}
			for j = 1, 10 do cols[j] = (d[3][j] and (qs(d[3][j]) .. '::varchar') or 'null::varchar') .. ((i == 1) and (' as C' .. istr(j)) or '') end
			sels[i] = 'select ' .. ssl(d[1]) .. ((i == 1) and ' as K' or '') .. ', ' .. table.concat(cols, ', ') .. ' from $' .. istr(#SHOWDEF - i + 1)
		end
		local ok, r = premote_t(table.concat(stmts, ' ->> ') .. ' ->> ' .. table.concat(sels, ' union all '), c_defs(10, true))
		if ok then
			SHOWS[db] = {}
			for _, d in ipairs(SHOWDEF) do SHOWS[db][d[1]] = {} end
			for i = 1, #r do
				local row = {}
				for j = 1, 10 do row[j] = r[i][j + 1] end
				local t = SHOWS[db][r[i][1]]
				if t then t[#t + 1] = row end
			end
		else
			SHOWS[db] = false
		end
	end
	if SHOWS[db] then return true, SHOWS[db][kind] end
	for _, d in ipairs(SHOWDEF) do
		if d[1] == kind then
			local sel = {}
			for j, c in ipairs(d[3]) do sel[j] = qs(c) .. '::varchar as C' .. istr(j) end
			return premote_t(d[2] .. ' in database ' .. qs(db) .. ' ->> select ' .. table.concat(sel, ', ') .. ' from $1', c_defs(#d[3]))
		end
	end
end
local SKIPPED = {}
local function skip_db(db, e)
	if SKIPPED[db] then return end
	SKIPPED[db] = true
	note('SKIPPED DATABASE', oneline(db) .. ' (' .. errtext(e) .. ')', true)
end
local function live_dbs()
	local out = {}
	for _, d in ipairs(DBS) do if not SKIPPED[d.name] then out[#out + 1] = d end end
	return out
end
-- schemas of one database (for the per-schema retry of a too large INFORMATION_SCHEMA result)
local function schemas_of(db)
	local ok, r = premote('show schemas in database ' .. qs(db), 't."name"', filt(SF, 't."name"', sl) .. ' and t."name" <> ' .. sl('INFORMATION_SCHEMA'))
	if not ok then return nil end
	local out = {}
	for i = 1, #r do out[#out + 1] = r[i][1] end
	table.sort(out)
	return out
end
-- one Snowflake query per database (fn(db, B, schema) - schema = nil: SCHEMA_FILTER), chunked into UNION ALL statements
-- below 100,000 bytes; a failing chunk is retried per database, a database that fails is skipped with a note,
-- "Information schema query returned too much data" is retried per schema first
local function remote_all(fn, exa_select, exa_where)
	local rows = {}
	local function addrows(r) for i = 1, #r do rows[#rows + 1] = r[i] end end
	local function one_db(d)
		local ok, r = premote(fn(d.name, qs(d.name), nil), exa_select, exa_where)
		if ok then addrows(r) return end
		local msg = errtext(r)
		if msg:lower():find('too much data', 1, true) then
			local list = schemas_of(d.name)
			if list then
				local got = {}
				for _, s in ipairs(list) do
					local ok2, r2 = premote(fn(d.name, qs(d.name), s), exa_select, exa_where)
					if not ok2 then skip_db(d.name, r2) return end
					got[#got + 1] = r2
				end
				for _, r2 in ipairs(got) do addrows(r2) end
				return
			end
		end
		skip_db(d.name, r)
	end
	local cur, cdb, len = {}, {}, 0
	local function flush()
		if #cur == 0 then return end
		if #cur == 1 then
			one_db(cdb[1])
		else
			local ok, r = premote(table.concat(cur, ' union all '), exa_select, exa_where)
			if ok then addrows(r) else for _, d in ipairs(cdb) do one_db(d) end end
		end
		cur, cdb, len = {}, {}, 0
	end
	for _, d in ipairs(live_dbs()) do
		local q = fn(d.name, qs(d.name), nil)
		if #cur > 0 and len + #q > 100000 then flush() end
		cur[#cur + 1] = q; cdb[#cdb + 1] = d; len = len + #q + 11
	end
	flush()
	return rows
end

-------------------------------------------------------------------------------------------------------------
-- metadata: ONE Snowflake query per database (tables, columns, views, schema comments) in one row shape
-- K, DBN, SCH, TN, A1..A7 (text), N1..N6 (number); UNION ALL over the databases in chunks below 100,000 bytes.
-- Relations: base tables (incl. transient, dynamic, hybrid, Iceberg) and, with MIGRATE_MATERIALIZED_VIEWS,
-- materialized views; views, external and event tables are listed only
-------------------------------------------------------------------------------------------------------------
local RELS, REL_BY = {}, {}
local function rkey(db, sch, tn) return db .. NL .. sch .. NL .. tn end
local function yes(v) return (not isnull(v)) and tostring(v):upper() == 'YES' end
local VIEWS = {}                     -- review section entries {label, def, comment, kind}
local MVS = {}                       -- materialized views by rkey
local DYNS = {}                      -- dynamic tables by rkey
local META = {T = {}, C = {}, V = {}, S = {}}
do
	local NV, NN = 'null::varchar', 'null::number(18,0)'
	local types_w = '(' .. ssl('BASE TABLE') .. (G_MV and (', ' .. ssl('MATERIALIZED VIEW')) or '') .. ')'
	local mr = remote_all(function(db, B, sch)
		local D = ssl(db)
		local q = {}
		q[#q + 1] = 'select ' .. ssl('T') .. ' as K, ' .. D .. ' as DBN, table_schema as SCH, table_name as TN, table_type as A1, is_transient as A2, is_dynamic as A3, ' ..
			'is_hybrid as A4, is_iceberg as A5, clustering_key as A6, left(comment, 100000) as A7, cast(row_count as number(18,0)) as N1, ' ..
			NN .. ' as N2, ' .. NN .. ' as N3, ' .. NN .. ' as N4, ' .. NN .. ' as N5, ' .. NN .. ' as N6 ' ..
			'from ' .. B .. '.information_schema.tables where table_schema <> ' .. ssl('INFORMATION_SCHEMA') .. ' and table_type <> ' .. ssl('VIEW') ..
			' and ' .. sch_w('table_schema', sch) .. ' and ' .. tab_w('table_name')
		q[#q + 1] = 'select ' .. ssl('C') .. ', ' .. D .. ', c.table_schema, c.table_name, c.column_name, c.data_type, c.is_nullable, left(c.column_default, 100000), ' ..
			'c.is_identity, c.collation_name, left(c.comment, 100000), cast(c.ordinal_position as number(18,0)), cast(c.numeric_precision as number(18,0)), ' ..
			'cast(c.numeric_scale as number(18,0)), cast(c.character_maximum_length as number(18,0)), cast(c.character_octet_length as number(18,0)), cast(c.datetime_precision as number(18,0)) ' ..
			'from ' .. B .. '.information_schema.columns c join ' .. B .. '.information_schema.tables t on t.table_schema = c.table_schema and t.table_name = c.table_name ' ..
			'where t.table_type in ' .. types_w .. ' and c.table_schema <> ' .. ssl('INFORMATION_SCHEMA') .. ' and ' .. sch_w('c.table_schema', sch) .. ' and ' .. tab_w('c.table_name')
		if G_VIEWS then
			q[#q + 1] = 'select ' .. ssl('V') .. ', ' .. D .. ', table_schema, table_name, left(view_definition, 1990000), is_secure, ' .. NV .. ', ' .. NV .. ', ' .. NV .. ', ' .. NV ..
				', left(comment, 100000), ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN ..
				' from ' .. B .. '.information_schema.views where table_schema <> ' .. ssl('INFORMATION_SCHEMA') .. ' and ' .. sch_w('table_schema', sch) .. ' and ' .. tab_w('table_name')
		end
		if G_COMM and not TGT then
			q[#q + 1] = 'select ' .. ssl('S') .. ', ' .. D .. ', schema_name, ' .. NV .. ', ' .. NV .. ', ' .. NV .. ', ' .. NV .. ', ' .. NV .. ', ' .. NV .. ', ' .. NV ..
				', left(comment, 100000), ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN .. ', ' .. NN ..
				' from ' .. B .. '.information_schema.schemata where comment is not null and schema_name <> ' .. ssl('INFORMATION_SCHEMA') .. ' and ' .. sch_w('schema_name', sch)
		end
		return table.concat(q, ' union all ')
	end, 't.*, upper(t."DBN"), upper(t."SCH"), upper(t."TN"), upper(t."DBN" || ' .. sl('_') .. ' || t."SCH"), upper(t."A1")')
	for i = 1, #mr do local k = mr[i][1]; if META[k] then META[k][#META[k] + 1] = mr[i] end end
end
-- row layout: 1 K, 2 DBN, 3 SCH, 4 TN, 5..11 A1..A7, 12..17 N1..N6, 18 upper(DBN), 19 upper(SCH), 20 upper(TN), 21 upper(DBN_SCH), 22 upper(A1)
local function new_rel(x, kind)
	local r = {db = x[2], sch = x[3], tn = x[4], kind = kind, cols = {}, colmap = {}}
	r.db_up, r.sch_up, r.tn_up, r.ds_up = x[18], x[19], x[20], x[21]
	if TGT then r.exa_schema = ICI and TGT_UP or TGT
	elseif FLAT then r.exa_schema = exa_id(r.db .. '_' .. r.sch, r.ds_up)
	else r.exa_schema = exa_id(r.sch, r.sch_up) end
	r.exa_table = exa_id(r.tn, r.tn_up)
	r.label = oneline(r.db) .. '.' .. oneline(r.sch) .. '.' .. oneline(r.tn)
	r.src = qs(r.db) .. '.' .. qs(r.sch) .. '.' .. qs(r.tn)
	r.migrate = true
	RELS[#RELS + 1] = r
	REL_BY[rkey(r.db, r.sch, r.tn)] = r
	return r
end
do
	local tr = META.T
	for i = 1, #tr do
		local x = tr[i]
		local tt = str(x[5]) or ''
		local label = oneline(x[2]) .. '.' .. oneline(x[3]) .. '.' .. oneline(x[4])
		local rows = (not isnull(x[12])) and tonumber(x[12]) or nil
		if tt == 'BASE TABLE' then
			local r = new_rel(x, 'T')
			r.transient, r.dynamic, r.hybrid, r.iceberg = yes(x[6]), yes(x[7]), yes(x[8]), yes(x[9])
			r.ck, r.rows, r.comment = str(x[10]), rows, str(x[11])
			if r.dynamic then DYNS[rkey(r.db, r.sch, r.tn)] = r end
		elseif tt == 'MATERIALIZED VIEW' then
			local mv = {db = x[2], sch = x[3], tn = x[4], label = label, comment = str(x[11])}
			MVS[rkey(x[2], x[3], x[4])] = mv
			if G_MV then
				local r = new_rel(x, 'MV')
				r.ck, r.rows, r.comment = str(x[10]), rows, str(x[11])
				mv.rel = r
			end
		elseif tt == 'EXTERNAL TABLE' then
			note('EXTERNAL TABLE', 'external table ' .. label .. ' is not migrated (its data lives in files of a stage - load the files into Exasol directly)', false)
		elseif tt == 'EVENT TABLE' then
			note('EVENT TABLE', 'event table ' .. label .. ' is not migrated (Snowflake telemetry table)', false)
		else
			note('TABLE KIND', 'object ' .. label .. ' of type ' .. oneline(tt) .. ' is not migrated', false)
		end
	end
end

-- views, materialized view and dynamic table definitions (review section; the definitions of migrated dynamic tables
-- and materialized views are listed also with GENERATE_VIEWS = false)
do
	local vr = META.V
	for i = 1, #vr do
		local x = vr[i]
		local v = {db = x[2], sch = x[3], tn = x[4], def = str(x[5]), secure = yes(x[6]), comment = str(x[11]), kind = 'VIEW'}
		v.label = oneline(v.db) .. '.' .. oneline(v.sch) .. '.' .. oneline(v.tn)
		VIEWS[#VIEWS + 1] = v
	end
	-- SHOW MATERIALIZED VIEWS / SHOW DYNAMIC TABLES only for databases that have such objects
	local need_mv, need_dyn = {}, {}
	for _, mv in pairs(MVS) do if G_VIEWS or mv.rel then need_mv[mv.db] = true end end
	for _, r in pairs(DYNS) do need_dyn[r.db] = true end
	for _, d in ipairs(live_dbs()) do
		if need_mv[d.name] then
			-- SHOW MATERIALIZED VIEWS has a column type the JDBC import does not support: projected with ->> (show_rows)
			local ok, r = show_rows(d.name, 'V')
			if not ok then for _, mv in pairs(MVS) do if mv.db == d.name then mv.err = errtext(r) end end end
			if ok then
				for i = 1, #r do
					local mv = MVS[rkey(d.name, r[i][1], r[i][2])]
					if mv then mv.def = str(r[i][3]); mv.secure = (str(r[i][4]) or ''):lower() == 'true' end
				end
			end
		end
		if need_dyn[d.name] then
			local ok, r = show_rows(d.name, 'D')
			if ok then
				for i = 1, #r do
					local dt = DYNS[rkey(d.name, r[i][1], r[i][2])]
					if dt then dt.def = str(r[i][3]) end
				end
			end
		end
	end
	for _, mv in pairs(MVS) do
		if G_VIEWS or mv.rel then VIEWS[#VIEWS + 1] = {label = mv.label, def = mv.def, secure = mv.secure, comment = mv.comment, kind = 'MV', mv = mv, err = mv.err} end
	end
	for _, r in pairs(DYNS) do
		VIEWS[#VIEWS + 1] = {label = r.label, def = r.def, comment = r.comment, kind = 'DYN', rel = r}
	end
	for _, v in ipairs(VIEWS) do if v.def and trim(v.def) == '' then v.def = nil end end
	table.sort(VIEWS, function(a, b) if a.label ~= b.label then return a.label < b.label end return a.kind < b.kind end)
end

table.sort(RELS, function(a, b) if a.exa_schema ~= b.exa_schema then return a.exa_schema < b.exa_schema end
	if a.exa_table ~= b.exa_table then return a.exa_table < b.exa_table end return a.label < b.label end)

-- target names: system schemas, length, collisions
for _, r in ipairs(RELS) do
	local u = r.exa_schema:upper()
	if u == 'SYS' or u == 'EXA_STATISTICS' or u == 'EXA_SYSTEM' then
		fail('target schema ' .. r.exa_schema .. ' collides with an Exasol system schema - set (another) TARGET_SCHEMA')
	end
	if ulen(r.exa_schema) > 128 or ulen(r.exa_table) > 128 then
		r.migrate = false
		note('NAME TOO LONG', 'table ' .. r.label .. ' maps to an Exasol name longer than 128 characters (' .. oneline(r.exa_schema) .. '.' .. oneline(r.exa_table) .. ') and is not migrated', true)
	end
end
do
	local seen = {}
	for _, r in ipairs(RELS) do
		if r.migrate or r.collided then
			local k = r.exa_schema .. NL .. r.exa_table
			if seen[k] then
				seen[k].migrate = false; seen[k].collided = true; r.migrate = false; r.collided = true
				note('NAME COLLISION', 'source tables ' .. seen[k].label .. ' and ' .. r.label .. ' map to the same Exasol table ' .. oneline(r.exa_schema) .. '.' .. oneline(r.exa_table) ..
				     ' - neither is migrated; use ' .. (ICI and 'IDENTIFIER_CASE_INSENSITIVE = false, ' or '') .. ((not FLAT and not TGT) and 'FLATTEN_DB_TO_SCHEMA = true, ' or '') ..
				     (TGT and 'separate TARGET_SCHEMA runs' or 'separate runs with TARGET_SCHEMA') .. ' or rename one of the tables', true)
			else
				seen[k] = r
			end
		end
	end
	local sdone = {}
	for _, r in ipairs(RELS) do
		if r.migrate and RESERVED[r.exa_schema:upper()] and not sdone[r.exa_schema] then
			sdone[r.exa_schema] = true
			note('RESERVED NAME', 'the schema name ' .. oneline(r.exa_schema) .. ' is a reserved word in Exasol and must be quoted in queries', false)
		end
	end
end

-------------------------------------------------------------------------------------------------------------
-- columns (from the combined metadata query)
-------------------------------------------------------------------------------------------------------------
do
	local cr = META.C
	for i = 1, #cr do
		local x = cr[i]
		local r = REL_BY[rkey(x[2], x[3], x[4])]
		if r then
			r.cols[#r.cols + 1] = {num = int(x[12]), name = x[5], dt = (str(x[6]) or ''):upper(), np = int(x[13]), ns = int(x[14]), cml = int(x[15]), col = int(x[16]),
			                       dtp = int(x[17]), nullable = (str(x[7]) or 'YES'):upper() ~= 'NO', def = str(x[8]), identity = yes(x[9]),
			                       coll = str(x[10]), comment = str(x[11]), name_up = x[22]}
		end
	end
end
-- relations of a database that was skipped while reading are not migrated
for _, r in ipairs(RELS) do if SKIPPED[r.db] then r.migrate = false end end
do
	local keep = {}
	for _, v in ipairs(VIEWS) do if not SKIPPED[(v.mv and v.mv.db) or (v.rel and v.rel.db) or v.db] then keep[#keep + 1] = v end end
	VIEWS = keep
end

-------------------------------------------------------------------------------------------------------------
-- type mapping: Exasol type + Snowflake source expression per column
-------------------------------------------------------------------------------------------------------------
local function cut(e) if TRUNC then return 'substr(' .. e .. ', 1, 2000000)' end return e end
local function fguard(v)
	-- FLOAT value without inf / -inf / NaN (Exasol has none; NaN = NaN is TRUE in Snowflake)
	-- (abs(NaN) < inf is FALSE: Snowflake orders NaN above inf; NULL stays NULL)
	return 'iff(abs(' .. v .. ')<' .. ssl('inf') .. '::float,' .. v .. ',null)'
end
local TSFMT = 'YYYY-MM-DD HH24:MI:SS.FF9'      -- timestamp text format on both sides (session NLS_TIMESTAMP_FORMAT during the IMPORTs)
local function oor(kind, x, p, name)
	-- kind: date, ntz, ltz (x = the UTC value as TIMESTAMP_NTZ); applies TEMPORAL_OUT_OF_RANGE outside the Exasol range
	local frac = (p and p > 0) and ('.' .. string.rep('9', p)) or ''
	local lo, hi, fn
	if kind == 'date' then lo, hi, fn = ssl('0001-01-01') .. '::date', ssl('9999-12-31') .. '::date', 'to_date'
	elseif kind == 'ntz' then lo, hi, fn = ssl('0001-01-01 00:00:00') .. '::timestamp_ntz(9)', ssl('9999-12-31 23:59:59' .. frac) .. '::timestamp_ntz(9)', 'to_timestamp_ntz'
	else lo, hi, fn = ssl('0001-01-02 00:00:00') .. '::timestamp_ntz(9)', ssl('9999-12-30 23:59:59' .. frac) .. '::timestamp_ntz(9)', 'to_timestamp_ntz' end
	if OORMODE == 'NULL' then
		return 'case when ' .. x .. ' >= ' .. lo .. ' and ' .. x .. ' <= ' .. hi .. ' then ' .. x .. ' end'
	elseif OORMODE == 'CLAMP' then
		return 'case when ' .. x .. ' < ' .. lo .. ' then ' .. lo .. ' when ' .. x .. ' > ' .. hi .. ' then ' .. hi .. ' else ' .. x .. ' end'
	end
	-- FAIL: the source query fails with a message that names the column and the value
	return 'case when ' .. x .. ' is null or (' .. x .. ' >= ' .. lo .. ' and ' .. x .. ' <= ' .. hi .. ') then ' .. x .. ' else ' .. fn .. '(' ..
	       ssl('TEMPORAL_OUT_OF_RANGE column ' .. usub(oneline(name), 128) .. ' value ') .. ' || to_varchar(' .. x .. ((kind == 'date') and '' or (', ' .. ssl(TSFMT))) .. ') || ' .. ssl(' (year ') .. ' || to_varchar(year(' .. x .. ')) || ' .. ssl(')') .. ') end'
end
local function map_col(col)
	-- returns {typ, src, cls, ...}; cls: dec, dbl, bool, date, ts, tsz, text
	local c = qs(col.name)
	local t = col.dt
	local m = {cls = 'text'}
	if t == 'NUMBER' or t == 'DECIMAL' or t == 'NUMERIC' then
		local p, s = col.np or 38, col.ns or 0
		local function nsrc(x, prec) if FAST or prec <= 18 then return x end return 'to_varchar(' .. x .. ')' end
		if p <= 36 then
			m.typ = 'DECIMAL(' .. istr(p) .. ',' .. istr(s) .. ')'; m.cls = 'dec'; m.p = p; m.s = s; m.exact = true; m.distinct = true; m.raw = c; m.src = nsrc(c, p)
		elseif DECOF == 'DOUBLE' then
			m.typ = 'DOUBLE'; m.cls = 'dbl'; m.flt = true; m.fv = 'to_double(' .. c .. ')'
		elseif DECOF == 'VARCHAR' then
			m.typ = 'VARCHAR(50) ASCII'; m.src = 'to_varchar(' .. c .. ')'
		else
			-- CAP: keep the scale; a scale above 35 is rounded to 35 so that at least one integer digit remains; values with
			-- more integer digits than 36 - scale make the IMPORT fail loudly
			local cs = math.min(s, 35)
			m.typ = 'DECIMAL(36,' .. istr(cs) .. ')'; m.cls = 'dec'; m.p = 36; m.s = cs; m.exact = true
			if cs < s then m.capped = true; m.raw = 'round(' .. c .. ', 35)'; m.src = FAST and m.raw or ('to_varchar(' .. m.raw .. ')')
			else m.raw = c; m.src = nsrc(c, p); m.distinct = true end
		end
	elseif t == 'FLOAT' or t == 'DOUBLE' or t == 'REAL' or t == 'DOUBLE PRECISION' then
		m.typ = 'DOUBLE'; m.cls = 'dbl'; m.flt = true; m.fv = c
	elseif t == 'TEXT' or t == 'VARCHAR' or t == 'STRING' or t == 'CHAR' or t == 'CHARACTER' then
		local n = col.cml
		if n == nil or n < 1 or n > 2000000 then m.typ = 'VARCHAR(2000000) UTF8'; m.src = cut(c); m.cutting = TRUNC
		else m.typ = 'VARCHAR(' .. istr(n) .. ') UTF8'; m.src = c end
		m.plain = true
	elseif t == 'BINARY' or t == 'VARBINARY' then
		if BINMODE == 'SKIP' then m.skipped = true; m.typ = '-'; m.src = 'null'; return m end
		local n = col.col or col.cml
		local len = (n == nil or n < 1 or 2 * n > 2000000) and 2000000 or 2 * n
		m.typ = 'VARCHAR(' .. istr(len) .. ') ASCII'; m.src = 'hex_encode(' .. c .. ')'; m.binary = true
	elseif t == 'BOOLEAN' then
		m.typ = 'BOOLEAN'; m.cls = 'bool'; m.distinct = true; m.src = c
	elseif t == 'DATE' then
		m.typ = 'DATE'; m.cls = 'date'; m.distinct = true; m.src = oor('date', c, 0, col.name)
	elseif t == 'TIME' then
		m.typ = 'VARCHAR(18) ASCII'; m.src = 'to_char(' .. c .. ', ' .. ssl('HH24:MI:SS.FF9') .. ')'
	elseif t == 'TIMESTAMP_NTZ' or t == 'DATETIME' then
		local p = math.min(col.dtp or 9, 9)
		m.typ = 'TIMESTAMP(' .. istr(p) .. ')'; m.cls = 'ts'; m.tsp = p; m.distinct = true; m.chkv = oor('ntz', c, p, col.name)
		m.src = 'to_varchar(' .. m.chkv .. ', ' .. ssl(TSFMT) .. ')'                     -- as text: the typed JDBC transfer shifts days before 1582
	elseif t == 'TIMESTAMP_LTZ' or t == 'TIMESTAMP_TZ' then
		local p = math.min(col.dtp or 9, 9)
		m.typ = 'TIMESTAMP(' .. istr(p) .. ') WITH LOCAL TIME ZONE'; m.cls = 'tsz'; m.tsp = p
		m.chkv = oor('ltz', 'convert_timezone(' .. ssl('UTC') .. ', ' .. c .. ')::timestamp_ntz', p, col.name)
		m.src = 'to_varchar(' .. m.chkv .. ', ' .. ssl(TSFMT) .. ')' 
	elseif t == 'VARIANT' or t == 'OBJECT' or t == 'ARRAY' or t == 'MAP' then
		m.typ = 'VARCHAR(2000000) UTF8'; m.src = cut('to_json(cast(' .. c .. ' as variant))'); m.cutting = TRUNC; m.structured = true
	elseif t == 'GEOGRAPHY' or t == 'GEOMETRY' then
		m.typ = 'VARCHAR(2000000) UTF8'; m.src = cut('st_astext(' .. c .. ')'); m.cutting = TRUNC; m.structured = true
	elseif t == 'VECTOR' then
		m.typ = 'VARCHAR(2000000) ASCII'; m.src = cut('to_json(' .. c .. '::array)'); m.cutting = TRUNC; m.structured = true
	elseif t == 'FILE' then
		m.typ = 'VARCHAR(2000000) UTF8'; m.catchall = 'JSON text of its file reference (stage, path, URL, type, size, etag, last modified UTC) - the file content is not copied'
		m.src = cut('case when ' .. c .. ' is null then null else to_json(object_construct_keep_null(' .. ssl('STAGE') .. ', fl_get_stage(' .. c .. '), ' ..
			ssl('RELATIVE_PATH') .. ', fl_get_relative_path(' .. c .. '), ' .. ssl('STAGE_FILE_URL') .. ', fl_get_stage_file_url(' .. c .. '), ' ..
			ssl('CONTENT_TYPE') .. ', fl_get_content_type(' .. c .. '), ' .. ssl('SIZE') .. ', fl_get_size(' .. c .. '), ' .. ssl('ETAG') .. ', fl_get_etag(' .. c .. '), ' ..
			ssl('LAST_MODIFIED_UTC') .. ', to_varchar(convert_timezone(' .. ssl('UTC') .. ', fl_get_last_modified(' .. c .. '))::timestamp_ntz, ' .. ssl('YYYY-MM-DD HH24:MI:SS.FF3') .. '))) end')
		m.cutting = TRUNC
	elseif t == 'DECFLOAT' then
		m.typ = 'VARCHAR(64) ASCII'; m.src = 'to_varchar(' .. c .. ')'; m.decfloat = true
	else
		m.typ = 'VARCHAR(2000000) UTF8'; m.src = cut('to_varchar(' .. c .. ')'); m.cutting = TRUNC; m.catchall = 'VARCHAR(2000000) text (TO_VARCHAR) - review it'
	end
	if m.flt then m.g = fguard(m.fv); m.src = m.g end
	return m
end

-------------------------------------------------------------------------------------------------------------
-- DEFAULT mapping (validated per mapped type; returns ' DEFAULT ...', or nil + reason)
-------------------------------------------------------------------------------------------------------------
local QM = string.char(63)       -- question mark (kept out of the script text: DbVisualizer parameter marker)
local COLON = string.char(58)    -- colon (a colon before a quote is a DbVisualizer parameter marker too)
local function unwrap(d)
	d = trim(d)
	while d:sub(1, 1) == '(' and d:sub(-1) == ')' do
		local depth, ok, inq = 0, true, false
		for i = 1, #d do
			local ch = d:sub(i, i)
			if ch == SQ then inq = not inq
			elseif not inq then
				if ch == '(' then depth = depth + 1
				elseif ch == ')' then depth = depth - 1; if depth == 0 and i < #d then ok = false break end end
			end
		end
		if not ok then break end
		d = trim(d:sub(2, -2))
	end
	return d
end
local function strlit(v)
	-- a Snowflake string literal 'text' (quotes doubled); texts with a backslash escape are not taken over
	local s = v:match('^' .. SQ .. '(.*)' .. SQ .. '$')
	if s == nil or (s:gsub(SQ .. SQ, '')):find(SQ) or s:find(BSL, 1, true) then return nil end
	return (s:gsub(SQ .. SQ, SQ))
end
local function typed_lit(v)
	-- 'x'::TYPE, CAST('x' AS TYPE), TO_DATE('x'), TO_TIMESTAMP...('x'), DATE 'x', TIMESTAMP 'x' -> 'x'
	local u = v:upper()
	local a = v:match('^(' .. SQ .. '.*' .. SQ .. ')%s*' .. COLON .. COLON .. '%s*[%w_ %(%),]+$')
	if a then return strlit(a) end
	if u:match('^CAST%s*%(') and u:match('%s+AS%s+[%w_ %(%),]+%)$') then
		local inner = v:match('^[Cc][Aa][Ss][Tt]%s*%((.*)%s+[Aa][Ss]%s+[%w_ %(%),]+%)$')
		if inner then return strlit(trim(inner)) end
	end
	local f, inner = u:match('^([%w_]+)%s*%((.*)%)$')
	if f == 'TO_DATE' or f == 'DATE' or f == 'TO_TIMESTAMP' or f == 'TO_TIMESTAMP_NTZ' or f == 'TO_TIMESTAMP_LTZ' or f == 'TO_TIMESTAMP_TZ' then
		return strlit(trim(v:match('^[%w_]+%s*%((.*)%)$')))
	end
	local kw, rest = u:match('^(%a+)%s+(' .. SQ .. '.*)$')
	if kw == 'DATE' or kw == 'TIMESTAMP' or kw == 'TIMESTAMP_NTZ' then return strlit(trim(v:match('^%a+%s+(' .. SQ .. '.*)$'))) end
	return nil
end
local function numparts(v)
	-- decimal literal -> sign, integer digits, fraction digits (nil if not a plain decimal literal)
	local sg, ip, fp = v:match('^([%+%-]' .. QM .. ')(%d*)%.' .. QM .. '(%d*)$')
	if sg == nil or (ip == '' and fp == '') then return nil end
	if not v:find('^[%+%-]' .. QM .. '%d*%.' .. QM .. '%d*$') then return nil end
	return (sg == '-') and '-' or '', ip, fp
end
local function round_dec(sg, ip, fp, s)
	-- round half away from zero to s fractional digits (string arithmetic); returns sign, int digits, frac digits
	ip = (ip == '') and '0' or ip
	if #fp <= s then return sg, ip, fp .. string.rep('0', s - #fp) end
	local keep, nxt = fp:sub(1, s), tonumber(fp:sub(s + 1, s + 1))
	local digits = ip .. keep
	if nxt >= 5 then
		local t, carry = {}, 1
		for i = #digits, 1, -1 do
			local dd = tonumber(digits:sub(i, i)) + carry
			carry = (dd >= 10) and 1 or 0
			t[i] = istr(dd % 10)
		end
		digits = (carry == 1 and '1' or '') .. table.concat(t)
	end
	return sg, digits:sub(1, #digits - s), digits:sub(#digits - s + 1)
end
local NOW = {['CURRENT_TIMESTAMP()'] = 'L', ['CURRENT_TIMESTAMP'] = 'L', ['LOCALTIMESTAMP()'] = 'L', ['LOCALTIMESTAMP'] = 'L', ['GETDATE()'] = 'L',
             ['SYSTIMESTAMP()'] = 'L', ['SYSDATE()'] = 'U', ['CURRENT_DATE()'] = 'D', ['CURRENT_DATE'] = 'D'}
local function parse_ts(s)
	local y, mo, d, rest = s:match('^(%d%d%d%d)%-(%d%d)%-(%d%d)(.*)$')
	if not y or tonumber(mo) < 1 or tonumber(mo) > 12 or tonumber(d) < 1 or tonumber(y) < 1 then return nil end
	local yy, mm = tonumber(y), tonumber(mo)
	local mdays = ({31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31})[mm]
	if mm == 2 and ((yy % 4 == 0 and yy % 100 ~= 0) or yy % 400 == 0) then mdays = 29 end
	if tonumber(d) > mdays then return nil end
	local hh, mi, ss, fr = '00', '00', '00', ''
	if rest ~= '' then
		local h2, m2, r2 = rest:match('^[T ](%d%d)' .. COLON .. '(%d%d)(.*)$')
		if not h2 then return nil end
		hh, mi = h2, m2
		if r2 ~= '' then
			local s2, f2 = r2:match('^' .. COLON .. '(%d%d)%.' .. QM .. '(%d*)$')
			if not s2 then return nil end
			ss, fr = s2, f2
		end
		if tonumber(hh) > 23 or tonumber(mi) > 59 or tonumber(ss) > 59 then return nil end
	end
	return y .. '-' .. mo .. '-' .. d, hh .. COLON .. mi .. COLON .. ss, fr
end

local function map_default(col, m)
	if col.identity then return '' end
	local d = col.def
	if d == nil or trim(d) == '' then return '' end
	if d:find(string.char(0), 1, true) then return nil, d end
	local v = unwrap(d)
	if v:upper() == 'NULL' then return '' end
	local vu = v:upper():gsub('%s', '')
	local fn = NOW[vu]
	-- Snowflake stores SYSDATE() as CAST(CONVERT_TIMEZONE('UTC', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_TZ(9))) AS TIMESTAMP_NTZ(9))
	if not fn and vu:match('^CAST%(CONVERT_TIMEZONE%(' .. SQ .. 'UTC' .. SQ .. ',CAST%(CURRENT_TIMESTAMP%(%d*%)ASTIMESTAMP_TZ%(%d+%)%)%)ASTIMESTAMP_NTZ%(%d+%)%)$') then fn = 'U' end
	-- CURRENT_TIMESTAMP() on an NTZ column may be stored as CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_NTZ(n))
	if not fn and vu:match('^CAST%(CURRENT_TIMESTAMP%(%d*%)ASTIMESTAMP_[NLT]+Z%(%d+%)%)$') then fn = 'L' end
	local s = strlit(v) or typed_lit(v)
	local cls = m.cls
	if cls == 'dec' then
		local lit = s or v
		local sg, ip, fp = numparts(lit)
		if not sg then return nil, d end
		local rs, ri, rf = round_dec(sg, ip, fp, m.s)
		ri = ri:gsub('^0+(%d)', '%1')
		if #ri:gsub('^0+', '') > m.p - m.s then return nil, d end
		return ' DEFAULT ' .. ((ri .. rf):find('[1-9]') and rs or '') .. ri .. ((m.s > 0) and ('.' .. rf) or '')
	elseif cls == 'dbl' and not m.fv:find('to_double', 1, true) then
		local lit = s or v
		local x = tonumber(lit)
		if x and x == x and x ~= math.huge and x ~= -math.huge and lit:find('^[%+%-]' .. QM .. '[%d%.]+[eE]' .. QM .. '[%+%-]' .. QM .. '%d*$') then return ' DEFAULT ' .. lit end
		return nil, d
	elseif cls == 'bool' then
		local u = (s or v):upper()
		if u == 'TRUE' or u == 'FALSE' then return ' DEFAULT ' .. u end
		return nil, d
	elseif cls == 'date' then
		if fn == 'D' then return ' DEFAULT CURRENT_DATE' end
		if s then local dd, tt = parse_ts(s); if dd and (tt == '00' .. COLON .. '00' .. COLON .. '00') then return ' DEFAULT DATE ' .. sl(dd) end end
		return nil, d
	elseif cls == 'ts' then
		if fn == 'L' then return ' DEFAULT CURRENT_TIMESTAMP' end
		if fn == 'U' then return ' DEFAULT CONVERT_TZ(CURRENT_TIMESTAMP, SESSIONTIMEZONE, ' .. sl('UTC') .. ')' end
		if s then
			local dd, tt, fr = parse_ts(s)
			if dd then
				if m.tsp and m.tsp > 0 and fr ~= '' then tt = tt .. '.' .. fr:sub(1, m.tsp) end
				return ' DEFAULT TIMESTAMP ' .. sl(dd .. ' ' .. tt)
			end
		end
		return nil, d
	elseif cls == 'tsz' then
		if fn == 'L' or fn == 'U' then return ' DEFAULT CURRENT_TIMESTAMP' end
		return nil, d
	elseif cls == 'text' and m.plain then
		local txt = s
		if txt == nil and numparts(v) then txt = v end
		if txt == nil or txt == '' then return nil, d end
		local maxlen = tonumber(m.typ:match('%((%d+)%)'))
		if maxlen and ulen(txt) > maxlen then return nil, d end
		if ulen(sl(txt)) > 2000 then return nil, d end
		return ' DEFAULT ' .. sl(txt)
	end
	return nil, d
end

-- BINARY(n): INFORMATION_SCHEMA.COLUMNS has no length for BINARY; SHOW COLUMNS has it (byteLength) - one call per
-- database with BINARY columns (unknown length -> VARCHAR(2000000))
if BINMODE == 'HEX' then
	local need = {}
	for _, r in ipairs(RELS) do
		if r.migrate then for _, col in ipairs(r.cols) do if col.dt == 'BINARY' or col.dt == 'VARBINARY' then need[r.db] = true end end end
	end
	for _, d in ipairs(live_dbs()) do
		if need[d.name] then
			local ok, br = premote_t('show columns in database ' .. qs(d.name) .. ' ->> select "schema_name"::varchar as C1, "table_name"::varchar as C2, "column_name"::varchar as C3, ' ..
				'parse_json("data_type"):byteLength::varchar as C4 from $1 where parse_json("data_type"):type::varchar = ' .. ssl('BINARY'), c_defs(4))
			if ok then
				for i = 1, #br do
					local r = REL_BY[rkey(d.name, br[i][1], br[i][2])]
					local n = tonumber(str(br[i][4]) or '')
					if r and n then for _, col in ipairs(r.cols) do if col.name == br[i][3] then col.col = n end end end
				end
			end
		end
	end
end
-- per relation: map columns, renames, collisions, notes
local ANY_CUT = false
for _, r in ipairs(RELS) do
	if r.migrate then
		table.sort(r.cols, function(a, b) return a.num < b.num end)
		local used, collide, reserved, allnames, ident, colls, capd, decf = {}, false, {}, {}, {}, {}, {}, {}
		r.srcnames = {}
		for _, col in ipairs(r.cols) do allnames[exa_id(col.name, col.name_up)] = true; r.srcnames[col.name] = true end
		for _, col in ipairs(r.cols) do
			col.m = map_col(col)
			if col.m.skipped then
				note('BINARY SKIP', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' (' .. col.dt .. ') is not migrated (BINARY_HANDLING = SKIP)', false)
			else
				local en = exa_id(col.name, col.name_up)
				if FORBIDDEN_COL[en] then
					local nn = en .. '_'
					while used[nn] or allnames[nn] do nn = nn .. '_' end
					note('RENAMED COLUMN', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' is migrated as ' .. oneline(nn) .. ' (' .. en .. ' is not allowed as an Exasol column name)', true)
					en = nn
				end
				if ulen(en) > 128 then
					collide = true
					note('NAME TOO LONG', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' has a name longer than 128 characters - the table is not migrated', true)
				end
				if used[en] then
					collide = true
					note('NAME COLLISION', 'columns of ' .. r.label .. ' map to the same Exasol column name ' .. oneline(en) .. ' - the table is not migrated; use IDENTIFIER_CASE_INSENSITIVE = false', true)
				end
				used[en] = true
				col.exa = en
				if RESERVED[en:upper()] then reserved[#reserved + 1] = oneline(en) end
				if col.m.cls == 'tsz' then r.has_tsz = true end
				if col.m.cls == 'ts' or col.m.cls == 'tsz' then r.has_ts = true end
				if col.m.flt then r.has_flt = true end
				if col.m.cutting then ANY_CUT = true end
				if col.identity then ident[#ident + 1] = oneline(col.name) end
				if col.coll and col.coll ~= '' then colls[#colls + 1] = oneline(col.name) .. ' (' .. oneline(col.coll) .. ')' end
				if col.m.capped then capd[#capd + 1] = oneline(col.name) .. ' NUMBER(' .. istr(col.np or 38) .. ',' .. istr(col.ns or 0) .. ') -> ' .. col.m.typ end
				if col.m.decfloat then decf[#decf + 1] = oneline(col.name) end
				if col.m.catchall then note('CATCH-ALL TYPE', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' (Snowflake type ' .. oneline(col.dt) .. ') is migrated as ' .. col.m.catchall, false) end
			end
		end
		local ncols = 0
		for _, col in ipairs(r.cols) do if col.exa then ncols = ncols + 1 end end
		if ncols == 0 then
			r.migrate = false
			note('NO COLUMNS', 'table ' .. r.label .. ' has no column that can be migrated (or its columns are not readable for the connection role) and is not migrated', true)
		end
		if collide then r.migrate = false end
		if r.migrate then
			if #capd > 0 then note('DECIMAL CAP', 'table ' .. r.label .. ': column(s) ' .. table.concat(capd, ', ') .. ' are rounded to 35 decimal places (DECIMAL_OVERFLOW = CAP; Exasol allows at most 36 digits) - a value that rounds up to 10 or more makes the IMPORT fail; use DOUBLE or VARCHAR to keep every digit', false) end
			if #decf > 0 then note('DECFLOAT', 'table ' .. r.label .. ': DECFLOAT column(s) ' .. table.concat(decf, ', ') .. ' are migrated as VARCHAR(64) exact decimal text (Exasol has no DECFLOAT)', false) end
			if #ident > 0 then note('IDENTITY', 'table ' .. r.label .. ': identity / autoincrement column ' .. table.concat(ident, ', ') .. ' is migrated as a plain column carrying its values (no IDENTITY in Exasol - inserts must supply the value)', false) end
			if #colls > 0 then note('COLLATION', 'table ' .. r.label .. ': column(s) ' .. table.concat(colls, ', ') .. ' have a collation in Snowflake - Exasol compares binary (case- and accent-sensitive), so comparisons, joins, keys and DISTINCT can behave differently', false) end
			if #reserved > 0 then note('RESERVED NAME', 'table ' .. r.label .. ' has columns whose names are reserved words in Exasol and must be quoted in queries: ' .. table.concat(reserved, ', '), false) end
			if RESERVED[r.exa_table:upper()] then note('RESERVED NAME', 'the table name ' .. oneline(r.exa_table) .. ' (' .. r.label .. ') is a reserved word in Exasol and must be quoted in queries', false) end
		end
		r.colmap = {}
		for _, col in ipairs(r.cols) do r.colmap[col.name] = col end
	end
end
if ANY_CUT then note('TRUNCATE', 'TRUNCATE_LONG_STRINGS = true cuts text, JSON, WKT and vector values longer than 2,000,000 characters - JSON, WKT and vector values cut this way are no longer valid (binary hex text is never cut)', true) end

-- notes about table kinds
for _, r in ipairs(RELS) do
	if r.migrate then
		if r.dynamic then note('DYNAMIC TABLE', 'dynamic table ' .. r.label .. ' is migrated as a table with its current content (snapshot); the refresh (target lag and definition) is not migrated - its definition is listed at the end of the output', false) end
		if r.hybrid then note('HYBRID TABLE', 'hybrid table ' .. r.label .. ' is read with one STATEMENT (row store); its keys are enforced in Snowflake' .. ((CSTATE == 'SET_AS_SOURCE') and ' and are enabled in the CONSTRAINT STATE section' or ''), false) end
		if r.iceberg then note('ICEBERG TABLE', 'Iceberg table ' .. r.label .. ' is migrated as a regular Exasol table (the data is copied; the external volume and catalog are not migrated)', false) end
		if r.kind == 'MV' then note('MATERIALIZED VIEW', 'materialized view ' .. r.label .. ' is migrated as a table with its current rows (snapshot, not refreshed)', false) end
	end
end
do
	local list = {}
	for _, mv in pairs(MVS) do if not mv.rel then list[#list + 1] = mv.label end end
	table.sort(list)
	for _, l in ipairs(list) do
		note('MATERIALIZED VIEW', 'materialized view ' .. l .. ' is not migrated (set MIGRATE_MATERIALIZED_VIEWS = true to copy its content as a table)' .. (G_VIEWS and ' - its definition is listed in the VIEWS section' or ''), false)
	end
end
for _, v in ipairs(VIEWS) do
	if v.def == nil and v.err then note('SECURE VIEW', 'the definition of ' .. v.label .. ' could not be read (' .. v.err .. ') - it is listed without its SQL', false)
	elseif v.def == nil and v.kind ~= 'DYN' then note('SECURE VIEW', 'the definition of ' .. ((v.kind == 'MV') and 'materialized view ' or 'view ') .. v.label .. ' is not available (secure view or not owner) - it is listed without its SQL', false) end
end

-------------------------------------------------------------------------------------------------------------
-- primary keys (SHOW PRIMARY KEYS) and foreign keys (SHOW IMPORTED KEYS), read by column name
-------------------------------------------------------------------------------------------------------------
local PK = {}
local FKS, FK_ORDER = {}, {}
do
	local need = {}
	for _, r in ipairs(RELS) do if r.migrate then need[r.db] = true end end
	for _, d in ipairs(live_dbs()) do
		if need[d.name] then
			local ok, pr = show_rows(d.name, 'P')
			if not ok then
				note('KEYS NOT READ', 'the primary keys of database ' .. oneline(d.name) .. ' are not migrated (' .. errtext(pr) .. ')', true)
			else
				for i = 1, #pr do
					local r = REL_BY[rkey(pr[i][1], pr[i][2], pr[i][3])]
					if r and r.migrate then
						PK[r] = PK[r] or {name = str(pr[i][6]), cols = {}}
						PK[r].cols[int(pr[i][5])] = pr[i][4]
					end
				end
			end
			local ok2, fr = show_rows(d.name, 'F')
			if not ok2 then
				note('KEYS NOT READ', 'the foreign keys of database ' .. oneline(d.name) .. ' are not migrated (' .. errtext(fr) .. ')', true)
			else
				for i = 1, #fr do
					local x = fr[i]
					local cr_ = REL_BY[rkey(x[1], x[2], x[3])]
					if cr_ and cr_.migrate then
						local key = x[1] .. NL .. x[2] .. NL .. x[3] .. NL .. x[4]
						local f = FKS[key]
						if not f then
							f = {db = x[1], sch = x[2], tn = x[3], name = x[4], pdb = x[6], psch = x[7], ptn = x[8], pairs = {}}
							FKS[key] = f; FK_ORDER[#FK_ORDER + 1] = key
						end
						f.pairs[#f.pairs + 1] = {ccol = x[5], pcol = x[9], seq = int(x[10])}
					end
				end
			end
		end
	end
	table.sort(FK_ORDER)
	for _, key in ipairs(FK_ORDER) do table.sort(FKS[key].pairs, function(a, b) return a.seq < b.seq end) end
end

local function widen(ct, pt)
	if ct == pt then return ct end
	local cp, cs = ct:match('^DECIMAL%((%d+),(%d+)%)$')
	local pp, ps = pt:match('^DECIMAL%((%d+),(%d+)%)$')
	if cp and pp then
		cp, cs, pp, ps = tonumber(cp), tonumber(cs), tonumber(pp), tonumber(ps)
		if pp - ps >= cp - cs and ps >= cs then return pt end
		return nil
	end
	local tp, tz = ct:match('^TIMESTAMP%((%d+)%)(.*)$')
	local pp2, pz = pt:match('^TIMESTAMP%((%d+)%)(.*)$')
	if tp and pp2 and tz == pz and tonumber(pp2) >= tonumber(tp) then return pt end
	local cl, cc = ct:match('^VARCHAR%((%d+)%) (%w+)$')
	local pl, pc = pt:match('^VARCHAR%((%d+)%) (%w+)$')
	if cl and pl and cc == pc and tonumber(pl) >= tonumber(cl) then return pt end
	return nil
end
local UNIQ = {}                       -- unique keys per database (read only when a foreign key does not match a primary key)
local function unique_keys(db)
	if UNIQ[db] == nil then
		UNIQ[db] = {}
		local ok, ur = show_rows(db, 'U')
		if ok then
			for i = 1, #ur do
				local k = rkey(db, ur[i][1], ur[i][2])
				UNIQ[db][k] = UNIQ[db][k] or {}
				UNIQ[db][k][ur[i][3]] = UNIQ[db][k][ur[i][3]] or {}
				UNIQ[db][k][ur[i][3]][ur[i][4]] = true
			end
		end
	end
	return UNIQ[db]
end
local function fk_reason(f, cr_, pr_)
	if not pr_ or not pr_.migrate then return 'its parent table ' .. oneline(f.pdb) .. '.' .. oneline(f.psch) .. '.' .. oneline(f.ptn) .. ' is not migrated' end
	local pk = PK[pr_]
	local npk = 0
	if pk then for _ in pairs(pk.cols) do npk = npk + 1 end end
	local pos = {}
	if pk then for i, cn in pairs(pk.cols) do pos[cn] = i end end
	local match = pk and npk == #f.pairs
	if match then for _, p in ipairs(f.pairs) do if not pos[p.pcol] then match = false end end end
	if not match then
		local uk = unique_keys(f.pdb)[rkey(f.pdb, f.psch, f.ptn)] or {}
		for un, ucols in pairs(uk) do
			local n, all = 0, true
			for _ in pairs(ucols) do n = n + 1 end
			for _, p in ipairs(f.pairs) do if not ucols[p.pcol] then all = false end end
			if all and n == #f.pairs then return 'it references the UNIQUE key ' .. oneline(un) .. ' of its parent, not its primary key (Exasol foreign keys always reference the primary key)' end
		end
		return 'it does not reference the primary key of its parent (Exasol foreign keys always reference the primary key)'
	end
	for _, p in ipairs(f.pairs) do
		p.pkpos = pos[p.pcol]
		local cc, pc = cr_.colmap[p.ccol], pr_.colmap[p.pcol]
		if not cc or not pc or not cc.exa or not pc.exa then return 'a key column is not migrated' end
	end
	return nil
end
do
	local changed, rounds = true, 0
	while changed and rounds < #FK_ORDER + 2 do
		changed, rounds = false, rounds + 1
		for _, key in ipairs(FK_ORDER) do
			local f = FKS[key]
			local cr_, pr_ = REL_BY[rkey(f.db, f.sch, f.tn)], REL_BY[rkey(f.pdb, f.psch, f.ptn)]
			if cr_ and cr_.migrate and not fk_reason(f, cr_, pr_) then
				local todo, ok = {}, true
				for _, p in ipairs(f.pairs) do
					local cc, pc = cr_.colmap[p.ccol], pr_.colmap[p.pcol]
					local cur = cc.newtyp or cc.m.typ
					local nt = widen(cur, pc.newtyp or pc.m.typ)
					if not nt then ok = false break end
					if nt ~= cur then todo[#todo + 1] = {cc, nt} end
				end
				if ok then for _, t in ipairs(todo) do t[1].newtyp = t[2]; changed = true end end
			end
		end
	end
end
for _, r in ipairs(RELS) do
	if r.migrate then
		for _, col in ipairs(r.cols) do
			if col.newtyp then note('WIDENED COLUMN', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' is created as ' .. col.newtyp .. ' (the type of the referenced primary key) instead of ' .. col.m.typ, false) end
		end
	end
end
local FK_OUT, FK_SIG = {}, {}
for _, key in ipairs(FK_ORDER) do
	local f = FKS[key]
	local cr_, pr_ = REL_BY[rkey(f.db, f.sch, f.tn)], REL_BY[rkey(f.pdb, f.psch, f.ptn)]
	if cr_ and cr_.migrate then
		local flabel = cr_.label .. ' (' .. oneline(f.name) .. ')'
		local why = fk_reason(f, cr_, pr_)
		if not why then
			table.sort(f.pairs, function(a, b) return a.pkpos < b.pkpos end)
			for _, p in ipairs(f.pairs) do
				local cc, pc = cr_.colmap[p.ccol], pr_.colmap[p.pcol]
				local ct, pt = cc.newtyp or cc.m.typ, pc.newtyp or pc.m.typ
				if ct ~= pt then why = 'the column types differ (' .. ct .. ' / ' .. pt .. ') and cannot be widened losslessly' break end
			end
			if not why then
				local sig = {key:match('^(.*)' .. NL .. '[^' .. NL .. ']*$'), rkey(f.pdb, f.psch, f.ptn)}
				for _, p in ipairs(f.pairs) do sig[#sig + 1] = p.ccol end
				sig = table.concat(sig, NL)
				local kept = FK_SIG[sig]
				if kept then
					why = 'it is identical to foreign key ' .. oneline(kept.name) .. ' (same columns and parent; Exasol allows only one)'
				else
					FK_SIG[sig] = f; f.exa_name = f.name; f.cr, f.pr = cr_, pr_
					FK_OUT[#FK_OUT + 1] = f
				end
			end
		end
		if why then note('SKIPPED FOREIGN KEY', 'foreign key ' .. flabel .. ' is not migrated because ' .. why, true) end
	end
end
if ICI and #FK_OUT > 0 then
	local parts = {}
	for i, f in ipairs(FK_OUT) do parts[#parts + 1] = 'select ' .. istr(i) .. ' as i, upper(' .. sl(f.name) .. ') as u from sys.dual' end
	for k = 1, #parts, 500 do
		local ur = query('select i, u from (' .. table.concat(parts, ' union all ', k, math.min(k + 499, #parts)) .. ')')
		for j = 1, #ur do FK_OUT[int(ur[j][1])].exa_name = ur[j][2] end
	end
end
table.sort(FK_OUT, function(a, b)
	if a.cr.exa_schema ~= b.cr.exa_schema then return a.cr.exa_schema < b.cr.exa_schema end
	if a.cr.exa_table ~= b.cr.exa_table then return a.cr.exa_table < b.cr.exa_table end
	if a.exa_name ~= b.exa_name then return a.exa_name < b.exa_name end
	return a.name < b.name
end)
-- constraint names: unique per target schema (primary keys <TABLE>_PK first, then foreign keys with a suffix)
do
	local seen = {}
	local function uniq(schema, name)
		name = usub(name, 128)
		local base, n = usub(name, 120), 1
		while seen[schema .. NL .. name] do n = n + 1; name = base .. '_' .. istr(n) end
		seen[schema .. NL .. name] = true
		return name
	end
	for _, r in ipairs(RELS) do if r.migrate and PK[r] then r.pk_name = uniq(r.exa_schema, usub(r.exa_table, 125) .. '_PK') end end
	for _, f in ipairs(FK_OUT) do f.exa_name = uniq(f.cr.exa_schema, f.exa_name) end
end

-------------------------------------------------------------------------------------------------------------
-- row access and masking policies: POLICY_REFERENCES per migrated table (finds policies stored in any database, e.g. a
-- governance database outside DB_FILTER); the per-table calls are batched into UNION ALL statements below 100,000
-- bytes per database; a failing batch is split in halves down to the table that cannot be checked
-------------------------------------------------------------------------------------------------------------
do
	local RAP, MSK = {}, {}
	local bydb, order = {}, {}
	for _, r in ipairs(RELS) do
		if r.migrate then
			if not bydb[r.db] then bydb[r.db] = {}; order[#order + 1] = r.db end
			bydb[r.db][#bydb[r.db] + 1] = r
		end
	end
	local function piece(r, i)
		return 'select ' .. istr(i) .. ' as T, policy_kind as PKIND, ref_column_name as RCOL, policy_db as PDB, policy_schema as PSCH, policy_name as PN from table(' ..
			qs(r.db) .. '.information_schema.policy_references(ref_entity_name => ' .. ssl(qs(r.db) .. '.' .. qs(r.sch) .. '.' .. qs(r.tn)) .. ', ref_entity_domain => ' .. ssl('table') .. '))'
	end
	local unchecked = {}
	local function run(list)
		if #list == 0 then return end
		local q = {}
		for _, it in ipairs(list) do q[#q + 1] = it.q end
		local ok, pr = premote(table.concat(q, ' union all '))
		if ok then
			for i = 1, #pr do
				local it = list.byid[int(pr[i][1])]
				local kind = (str(pr[i][2]) or ''):upper()
				if it then
					local r = it.r
					local pol = oneline(tostring(pr[i][4])) .. '.' .. oneline(tostring(pr[i][5])) .. '.' .. oneline(tostring(pr[i][6]))
					if kind:find('ROW_ACCESS', 1, true) then RAP[r] = RAP[r] or pol
					elseif kind:find('MASKING', 1, true) then
						MSK[r] = MSK[r] or {}
						MSK[r][#MSK[r] + 1] = {str(pr[i][3]) or '(tag-based)', pol}
					end
				end
			end
		elseif #list == 1 then
			unchecked[#unchecked + 1] = list[1].r.label .. ' (' .. errtext(pr) .. ')'
		else
			local h = #list // 2
			local a2, b2 = {byid = list.byid}, {byid = list.byid}
			for i, it in ipairs(list) do if i <= h then a2[#a2 + 1] = it else b2[#b2 + 1] = it end end
			run(a2); run(b2)
		end
	end
	local id = 0
	for _, db in ipairs(order) do
		local cur, len, byid = {byid = {}}, 0, nil
		for _, r in ipairs(bydb[db]) do
			id = id + 1
			local it = {r = r, q = piece(r, id)}
			if #cur > 0 and len + #it.q > 100000 then run(cur); cur, len = {byid = {}}, 0 end
			cur[#cur + 1] = it; cur.byid[id] = it; len = len + #it.q + 11
		end
		run(cur)
	end
	table.sort(unchecked)
	for _, u in ipairs(unchecked) do note('POLICIES NOT CHECKED', 'the row access and masking policies of table ' .. u .. ' could not be read - the table may be migrated filtered or masked without a warning', true) end
	for _, r in ipairs(RELS) do
		if RAP[r] then note('ROW ACCESS POLICY', qname(r.db, r.sch, r.tn) .. ' - the IMPORT reads only the rows the role ' .. oneline(tostring(ROLE)) .. ' may see (policy ' .. RAP[r] .. '); use a role the policy exempts (the CHECK metric ROW_CNT_CATALOG shows the difference)', true) end
		if MSK[r] then
			table.sort(MSK[r], function(x, y) return x[1] < y[1] end)
			for _, c in ipairs(MSK[r]) do
				note('MASKING POLICY', qname(r.db, r.sch, r.tn, c[1]) .. ' - values may arrive masked for the role ' .. oneline(tostring(ROLE)) .. ' (policy ' .. c[2] .. '); use a role the policy exempts (CHECK_MIGRATION cannot detect masked values: Snowflake masks the source metrics too)', true)
			end
		end
	end
end

-------------------------------------------------------------------------------------------------------------
-- comments; Exasol accepts at most 2,000 characters
-------------------------------------------------------------------------------------------------------------
local COMMENTS = {}
local CTRL = '[' .. string.char(0) .. '-' .. string.char(8) .. string.char(11, 12) .. string.char(14) .. '-' .. string.char(31) .. string.char(127) .. ']'
local function ctext(txt, what)
	txt = txt:gsub(CTRL, ' ')                                                     -- NUL and other control characters (tab, LF, CR kept)
	if ulen(txt) > 2000 then
		note('COMMENT CUT', 'the comment of ' .. what .. ' has ' .. istr(ulen(txt)) .. ' characters and is cut to 2,000 (Exasol limit)', false)
		return usub(txt, 1996) .. ' ...'
	end
	return txt
end
if G_COMM then
	-- schema comments only where exactly one source schema maps to the target schema and TARGET_SCHEMA is not used
	if not TGT then
		local src_of = {}
		for _, r in ipairs(RELS) do
			if r.migrate then
				src_of[r.exa_schema] = src_of[r.exa_schema] or {}
				src_of[r.exa_schema][r.db .. NL .. r.sch] = r
			end
		end
		local sr = {}
		for i = 1, #META.S do local x = META.S[i]; sr[#sr + 1] = {x[2], x[3], x[11]} end
		local done = {}
		for i = 1, #sr do
			local db, sname, txt = sr[i][1], sr[i][2], str(sr[i][3])
			if txt and txt ~= '' then
				for es, srcs in pairs(src_of) do
					local n = 0
					for _ in pairs(srcs) do n = n + 1 end
					if n == 1 and srcs[db .. NL .. sname] and not done[es] then
						done[es] = true
						COMMENTS[#COMMENTS + 1] = {es, '', 0, 'COMMENT ON SCHEMA ' .. qi(es) .. ' IS ' .. sl(ctext(txt, 'schema ' .. oneline(db) .. '.' .. oneline(sname))) .. ';'}
					end
				end
			end
		end
	end
	for _, r in ipairs(RELS) do
		if r.migrate then
			if r.comment and r.comment ~= '' then
				COMMENTS[#COMMENTS + 1] = {r.exa_schema, r.exa_table, 0, 'COMMENT ON TABLE ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' IS ' .. sl(ctext(r.comment, 'table ' .. r.label)) .. ';'}
			end
			for _, col in ipairs(r.cols) do
				if col.exa and col.comment and col.comment ~= '' then
					COMMENTS[#COMMENTS + 1] = {r.exa_schema, r.exa_table, col.num, 'COMMENT ON COLUMN ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. '.' .. qi(col.exa) .. ' IS ' .. sl(ctext(col.comment, 'column ' .. r.label .. '.' .. oneline(col.name))) .. ';'}
				end
			end
		end
	end
	table.sort(COMMENTS, function(a, b) if a[1] ~= b[1] then return a[1] < b[1] end if a[2] ~= b[2] then return a[2] < b[2] end if a[3] ~= b[3] then return a[3] < b[3] end return a[4] < b[4] end)
end

-------------------------------------------------------------------------------------------------------------
-- parallel reading: RANGE of a column, else HASH(*) buckets (every STATEMENT is a separate Snowflake query)
-------------------------------------------------------------------------------------------------------------
-- AUTO only: from NODES on the nearest multiple of NODES (ties up) that is not above lim, else the largest multiple below lim
local function node_round(n, lim)
	if PS_AUTO and NODES and NODES > 0 and n >= NODES then
		n = NODES * math.floor(n / NODES + 0.5)
		if n > lim then n = NODES * math.floor(lim / NODES) end
	end
	return n
end
-- AUTO limits: the per-node limit (nil when NODES is unknown), the limit for an unknown row count, the HASH limit (nil: none)
local function auto_limits()
	local pn = (NODES and NODES > 0) and (AUTO_MAX_PER_NODE * NODES) or nil
	local u = math.min(PS, AUTO_MIN_LIMIT)
	if pn then u = math.min(u, pn) end
	local h = nil
	if AUTO_HASH_LIMIT then h = math.min(PS, AUTO_HASH_LIMIT); if pn then h = math.min(h, pn) end end
	return pn, u, h
end
-- STATEMENTs per table: 1 below PARALLEL_MIN_ROWS, for 0 / 1 rows and for hybrid tables; fixed = PS; AUTO = ceil(sqrt(rows /
-- 25000)), 2..L with L = min(PS, max(AUTO_MIN_LIMIT, ceil(rows / AUTO_ROWS_PER_STMT)), AUTO_MAX_PER_NODE x NODES), rounded to
-- the nodes; an unknown row count gets L = min(PS, AUTO_MIN_LIMIT, AUTO_MAX_PER_NODE x NODES)
local function want_n(r)
	if PS <= 1 or r.hybrid then return 1 end
	if r.rows ~= nil and (r.rows < PMIN or r.rows <= 1) then return 1 end
	if not PS_AUTO then return PS end
	local pn, u = auto_limits()
	local L = u
	if r.rows ~= nil then
		L = math.min(PS, math.max(AUTO_MIN_LIMIT, math.ceil(r.rows / AUTO_ROWS_PER_STMT)))
		if pn then L = math.min(L, pn) end
	end
	if L < 2 then return 1 end                                                   -- guard only (PS >= 4 in AUTO)
	local n = (r.rows == nil) and L or math.max(math.min(math.ceil(math.sqrt(r.rows / 25000)), L), 2)
	return node_round(n, L)
end
-- largest share of the rows in one RANGE range: pos = 1-based positions (1 .. n - 1) of the first occurrence of each merged
-- border in the border list, z = share of NULL rows (they go to the first range); k = #pos + 1 ranges
local function max_share(n, pos, z)
	z = z or 0
	local prev, best = 0, 0
	for j = 1, #pos + 1 do
		local p = (j <= #pos) and pos[j] or n
		local sh = (1 - z) * (p - prev) / n
		if j == 1 then sh = sh + z end
		if sh > best then best = sh end
		prev = p
	end
	return best
end
-- the split decision of a table with n wanted STATEMENTs (n >= 2), the single place for method, count and note text.
-- info: nil = no RANGE column; {col, err} = borders not readable; {col, k, share} = k RANGE ranges, largest row share.
-- AUTO: HASH with h = node_round(min(n, H), min(n, H)) STATEMENTs (H = HASH limit: every HASH STATEMENT reads the whole
-- table) when the RANGE ranges are too uneven - 2 x e < min(n, H) with e = 1 / largest share (implies 2 x k < min(n, H));
-- otherwise RANGE with the k ranges. Fixed: HASH with n when 2 x k < n, else RANGE.
local function split_plan(n, info)
	local k = info and info.k
	if not PS_AUTO then
		if k and 2 * k >= n then return 'RANGE', k, 'RANGE on ' .. info.col end
		local why = (not info) and 'no RANGE column' or (not k) and ('borders could not be read: ' .. tostring(info.err)) or
		            ('RANGE on ' .. info.col .. ' would give only ' .. istr(k) .. ' ranges')
		return 'HASH', n, 'HASH buckets (' .. why .. ')'
	end
	local _, _, H = auto_limits()
	local m = math.min(n, H or n)
	if k and 2 / info.share >= m then return 'RANGE', k, 'RANGE on ' .. info.col end
	local h = math.max(node_round(m, m), 1)
	local why
	if not info then why = 'no RANGE column'
	elseif not k then why = 'borders could not be read: ' .. tostring(info.err)
	elseif 2 * k < m then why = 'RANGE on ' .. info.col .. ' would give only ' .. istr(k) .. ' ranges'
	else why = 'RANGE on ' .. info.col .. ' would put about ' .. istr(math.floor(info.share * 100 + 0.5)) .. ' % of the rows into one STATEMENT' end
	if h < n then why = why .. ', ' .. istr(n) .. ' wanted - a HASH split uses at most ' .. istr(H) .. ', because every HASH STATEMENT reads the whole table' end
	return 'HASH', h, 'HASH buckets (' .. why .. ')'
end
if PS_AUTO then
	local pn, u, h = auto_limits()
	if VCPU and NODES and NODES > 0 then
		PS_NOTE = 'AUTO -> per table ceil(sqrt(rows / 25000)), at least 2, at most ' .. istr(PS) .. ' (Exasol VCPU ' .. istr(VCPU) .. ' / 2, 4..64), at most ' ..
		          istr(pn) .. ' (' .. istr(AUTO_MAX_PER_NODE) .. ' per node) and at most max(' .. istr(AUTO_MIN_LIMIT) .. ', ceil(rows / ' .. istr(AUTO_ROWS_PER_STMT) .. ')); ' ..
		          ((h and h == u) and ('a HASH split and an unknown row count at most ' .. istr(u)) or
		           ((h and ('a HASH split at most ' .. istr(h) .. ', ') or '') .. 'an unknown row count at most ' .. istr(u))) ..
		          ((NODES > 1) and ('; from ' .. istr(NODES) .. ' STATEMENTs on, rounded to the nearest multiple of the ' .. istr(NODES) .. ' nodes within these limits') or '')
	else
		PS_NOTE = 'AUTO -> per table ceil(sqrt(rows / 25000)), at least 2, at most ' .. istr(PS) .. ' (fallback; EXA_STATISTICS.EXA_SYSTEM_EVENTS not readable)'
	end
end
-- RANGE candidate: the first expression of the clustering key if it is a plain column, else a single-column primary key;
-- type NUMBER with scale 0, DATE, TIMESTAMP_NTZ / LTZ / TZ (LTZ / TZ compared as UTC TIMESTAMP_NTZ)
local function range_col(r)
	local function cand(col)
		if not col then return nil end
		local t, c = col.dt, qs(col.name)
		if (t == 'NUMBER' or t == 'DECIMAL' or t == 'NUMERIC') and (col.ns or 0) == 0 then return {col = col, kind = 'num', expr = c} end
		if t == 'DATE' then return {col = col, kind = 'date', expr = c} end
		if t == 'TIMESTAMP_NTZ' or t == 'DATETIME' then return {col = col, kind = 'ts', expr = c} end
		if t == 'TIMESTAMP_LTZ' or t == 'TIMESTAMP_TZ' then return {col = col, kind = 'ts', expr = 'convert_timezone(' .. ssl('UTC') .. ', ' .. c .. ')::timestamp_ntz'} end
		return nil
	end
	if r.ck and trim(r.ck) ~= '' then
		local inner = r.ck:match('^%s*[Ll][Ii][Nn][Ee][Aa][Rr]%s*%((.*)%)%s*$') or r.ck
		local depth, inq, first = 0, false, inner
		for i = 1, #inner do
			local ch = inner:sub(i, i)
			if ch == DQ then inq = not inq
			elseif not inq then
				if ch == '(' then depth = depth + 1 elseif ch == ')' then depth = depth - 1
				elseif ch == ',' and depth == 0 then first = inner:sub(1, i - 1) break end
			end
		end
		first = trim(first)
		local name
		if first:match('^[%a_][%w_%$]*$') then name = first:upper()
		elseif #first >= 2 and first:sub(1, 1) == DQ and first:sub(-1) == DQ then name = first:sub(2, -2):gsub(DQ .. DQ, DQ) end
		local c = cand(name and r.colmap[name])
		if c then return c end
	end
	local pk = PK[r]
	if pk then
		local n = 0
		for _ in pairs(pk.cols) do n = n + 1 end
		if n == 1 then return cand(r.colmap[pk.cols[1]]) end
	end
	return nil
end
-- RANGE borders: one Snowflake query per table, approx_percentile(k / n) of the column (dates / timestamps as a number),
-- converted back to typed literals; duplicate borders merged; nil + reason when they cannot be read (-> HASH)
local function border_sql(rc, n)
	-- one text with the n - 1 borders, comma separated (~ = no value)
	local x, back
	if rc.kind == 'num' then
		x = rc.expr
		back = function(q) return 'to_varchar(cast(round(' .. q .. ') as number(38,0)))' end
	elseif rc.kind == 'date' then
		x = 'datediff(day, ' .. ssl('1970-01-01') .. '::date, ' .. rc.expr .. ')'
		back = function(q) return 'to_varchar(dateadd(day, cast(round(' .. q .. ') as number(18,0)), ' .. ssl('1970-01-01') .. '::date), ' .. ssl('YYYY-MM-DD') .. ')' end
	else
		x = 'date_part(epoch_second, ' .. rc.expr .. ')'
		back = function(q) return 'to_varchar(dateadd(second, cast(round(' .. q .. ') as number(18,0)), ' .. ssl('1970-01-01 00:00:00') .. '::timestamp_ntz), ' .. ssl('YYYY-MM-DD HH24:MI:SS') .. ')' end
	end
	local parts = {}
	for k = 1, n - 1 do parts[k] = 'coalesce(' .. back('approx_percentile(' .. x .. ', ' .. string.format('%.6f', k / n) .. ')') .. ', ' .. ssl('~') .. ')' end
	-- + the share of NULL rows (they go to the first range): ';' .. z
	return table.concat(parts, ' || ' .. ssl(',') .. ' || ') .. ' || ' .. ssl(';') .. ' || coalesce(to_varchar(count_if(' .. rc.expr .. ' is null) / nullif(count(*), 0)), ' .. ssl('0') .. ')'
end
local function parse_borders(rc, n, v)
	-- {lits = typed literals (adjacent equal borders merged), pos = position of each kept border in the list, z = NULL share};
	-- nil + reason when a border is missing or outside the supported range
	if v == nil then return nil, 'no result' end
	local zt = v:match(';([^;]*)$')
	local z = tonumber(zt or '0') or 0
	if z < 0 or z > 1 then z = 0 end
	v = v:gsub(';[^;]*$', '')
	local pat
	if rc.kind == 'num' then pat = '^%-' .. string.char(63) .. '%d+$'
	elseif rc.kind == 'date' then pat = '^%d%d%d%d%-%d%d%-%d%d$'
	else pat = '^%d%d%d%d%-%d%d%-%d%d %d%d' .. string.char(58) .. '%d%d' .. string.char(58) .. '%d%d$' end
	local lits, pos, cnt = {}, {}, 0
	for b in (v .. ','):gmatch('([^,]*),') do
		cnt = cnt + 1
		b = trim(b)
		if b == '~' or b == '' then return nil, 'no values' end
		if not b:match(pat) then return nil, 'border ' .. oneline(b) .. ' outside the supported range' end
		local lit = (rc.kind == 'num') and b or (rc.kind == 'date') and (ssl(b) .. '::date') or (ssl(b) .. '::timestamp_ntz(9)')
		if #lits == 0 or lits[#lits] ~= lit then lits[#lits + 1] = lit; pos[#pos + 1] = cnt end
	end
	if cnt ~= n - 1 then return nil, 'unexpected border list' end
	-- the ranges are only disjoint for ascending borders
	for i = 2, #lits do
		local a, b = lits[i - 1], lits[i]
		if rc.kind == 'num' then
			local x, y = tonumber(a), tonumber(b)
			if x == nil or y == nil or y < x or (y == x and a ~= b and (#b < #a)) then return nil, 'borders not ascending' end
		elseif b < a then return nil, 'borders not ascending' end
	end
	return {lits = lits, pos = pos, z = z}
end
local function range_borders(r, rc, n)
	local ok, res = premote('select ' .. border_sql(rc, n) .. ' as B from ' .. r.src)
	if not ok then return nil, errtext(res) end
	if #res ~= 1 then return nil, 'no result' end
	return parse_borders(rc, n, str(res[1][1]))
end

-- the FROM of every STATEMENT of table r for n wanted STATEMENTs: RANGE of the candidate column or HASH(*) buckets, decided
-- once by split_plan on the borders of that n (cached per n in r.borders; pre-computed in batches before the generate loop)
local function split_froms(r, n, alias)
	if n <= 1 then return {r.src}, nil, 'SINGLE' end
	local rc = range_col(r)
	local info = nil
	if rc then
		r.borders = r.borders or {}
		if r.borders[n] == nil then
			local b, err = range_borders(r, rc, n)
			r.borders[n] = b or err
		end
		local b = r.borders[n]
		info = {col = qi(oneline(rc.col.name))}
		if type(b) == 'table' then info.k = #b.lits + 1; info.share = max_share(n, b.pos, b.z); info.b = b else info.err = b end
	end
	local method, cnt, how = split_plan(n, info)
	if method == 'RANGE' then
		local e, lits = rc.expr, info.b.lits
		local out = {r.src .. ' where (' .. e .. ' < ' .. lits[1] .. ' or ' .. e .. ' is null)'}
		for i = 2, #lits do out[#out + 1] = r.src .. ' where ' .. e .. ' >= ' .. lits[i - 1] .. ' and ' .. e .. ' < ' .. lits[i] end
		out[#out + 1] = r.src .. ' where ' .. e .. ' >= ' .. lits[#lits]
		return out, how, method
	end
	if cnt <= 1 then return {r.src}, how, method end
	local out = {}
	for q = 0, cnt - 1 do
		out[#out + 1] = '(select *, hash(*) as ' .. qs(alias) .. ' from ' .. r.src .. ') where mod(mod(' .. qs(alias) .. ', ' .. istr(cnt) .. ') + ' .. istr(cnt) .. ', ' .. istr(cnt) .. ') = ' .. istr(q)
	end
	return out, how, method
end

-------------------------------------------------------------------------------------------------------------
-- generate
-------------------------------------------------------------------------------------------------------------
local SIZE_LIMIT = 120000
local ROW_LIMIT = 1990000          -- one output row is VARCHAR(2000000)
-- STATEMENTs of one table: build(n) for the wanted n, then reduced (through the same split decision) while the IMPORT row
-- would exceed ROW_LIMIT; returns the build results and, after a reduction, the count of the first build
local function plan_statements(nt, build, fixed_len)
	local stmts, len, maxl, rawmax, how, meth = build(nt)
	local built0, reduced = #stmts, false
	while #stmts > 1 and len > ROW_LIMIT do
		local lim = math.min(math.max(1, math.floor((ROW_LIMIT - fixed_len - 80) / (maxl + 11))), #stmts - 1)
		stmts, len, maxl, rawmax, how, meth = build(node_round(lim, lim))
		reduced = true
	end
	return stmts, len, maxl, rawmax, how, meth, reduced and built0 or nil
end
-- the PARALLEL notes of one table (item texts in one place)
local function parallel_notes(r, nt, nb, how, meth, built0)
	local out = {}
	if built0 then
		out[#out + 1] = 'table ' .. r.label .. ' is read with ' .. istr(nb) .. ' instead of ' .. istr(built0) .. ' parallel STATEMENTs: every STATEMENT repeats the full select list, and its IMPORT must fit into one output row of 2,000,000 characters'
	end
	if nb > 1 then
		local _, u = auto_limits()
		out[#out + 1] = 'table ' .. r.label .. ' (' .. (r.rows and (istr(r.rows) .. ' rows') or ('row count unknown - at most ' .. istr(PS_AUTO and u or PS) .. ' STATEMENTs')) ..
		     ') is read with ' .. istr(nb) .. ' STATEMENTs (' .. how .. ((meth == 'RANGE' and nb < nt and not built0) and (', ' .. istr(nt) .. ' wanted - equal borders merged') or '') ..
		     '); each STATEMENT is a separate Snowflake query - do not write to the source tables during the load'
	end
	return out
end
local E_MIN = '-1074'
local function e_expr(g)
	-- binary exponent E of a double g such that g / 2^E is an integer with 53 significant bits (0 for 0, NULL for NULL)
	local e1 = 'greatest(floor(log(2, abs(' .. g .. '))) - 52, ' .. E_MIN .. ')'
	return 'case when ' .. g .. ' is null then null when ' .. g .. ' = 0 then 0 else case when abs(' .. g .. ' / power(2, ' .. e1 .. ')) >= 9007199254740992 then ' .. e1 .. ' + 1 ' ..
	       'when abs(' .. g .. ' / power(2, ' .. e1 .. ')) < 4503599627370496 and ' .. e1 .. ' > ' .. E_MIN .. ' then ' .. e1 .. ' - 1 else ' .. e1 .. ' end end'
end

add('-- ### Snowflake -> Exasol migration generated by ' .. SCRIPT_SCHEMA .. '.' .. exa.meta.script_name .. ' ###')
do
	local dbn = {}
	for _, d in ipairs(live_dbs()) do dbn[#dbn + 1] = oneline(d.name) end
	add('-- source Snowflake ' .. oneline(tostring(VER)) .. ' (account ' .. oneline(tostring(ACCOUNT)) .. ', region ' .. oneline(tostring(REGION)) .. ', role ' .. oneline(tostring(ROLE)) ..
	    ', warehouse ' .. oneline(tostring(WH)) .. '), databases: ' .. ((#dbn > 0) and table.concat(dbn, ', ') or '(none)') .. '; generated in an Exasol session with TIME_ZONE ' .. SESSION_TZ)
end
add('-- PARALLEL_STATEMENTS = ' .. PS_NOTE .. '; PARALLEL_MIN_ROWS = ' .. istr(PMIN))

local migrated = {}
local SUMNAME
for _, r in ipairs(RELS) do if r.migrate then migrated[#migrated + 1] = r end end
-- RANGE borders of all split tables in few remote calls (UNION ALL chunks); a failing chunk leaves the per-table query
do
	local list = {}
	for _, r in ipairs(migrated) do
		local n = want_n(r)
		if n > 1 then
			local rc = range_col(r)
			if rc then list[#list + 1] = {r = r, rc = rc, n = n, q = border_sql(rc, n)} end
		end
	end
	if #list > 1 then
		local cur, len = {}, 0
		local function flush()
			if #cur == 0 then return end
			local q = {}
			for _, it in ipairs(cur) do q[#q + 1] = 'select ' .. istr(it.i) .. ' as T, ' .. it.q .. ' as B from ' .. it.r.src end
			local ok, res = premote(table.concat(q, ' union all '))
			if ok then
				for j = 1, #res do
					local it = list[int(res[j][1])]
					local b, e = parse_borders(it.rc, it.n, str(res[j][2]))
					it.r.borders = it.r.borders or {}
					it.r.borders[it.n] = b or e
				end
			end
			cur, len = {}, 0
		end
		for i, it in ipairs(list) do
			it.i = i
			local sz = #it.q + #it.r.src + 40
			if #cur > 0 and len + sz > 100000 then flush() end
			cur[#cur + 1] = it; len = len + sz
		end
		flush()
	end
end

for _, r in ipairs(migrated) do
	-- column definitions
	r.defs = {}
	local empty_note = false
	for _, col in ipairs(r.cols) do
		if col.exa then
			local m = col.m
			local typ = col.newtyp or m.typ
			local d, why = map_default(col, m)
			if d == nil then
				d = ''
				note('SKIPPED DEFAULT', 'column ' .. r.label .. '.' .. oneline(col.name) .. ' default ' .. oneline(why) .. ' is not migrated (not representable for ' .. typ .. ')', false)
			end
			local nn = ''
			local nn_ok = m.cls == 'dec' or m.cls == 'bool' or ((m.cls == 'date' or m.cls == 'ts' or m.cls == 'tsz') and OORMODE ~= 'NULL')
			if not col.nullable and nn_ok then nn = ' NOT NULL' end
			if not col.nullable and not nn_ok then if m.cls == 'date' or m.cls == 'ts' or m.cls == 'tsz' then r.nn_oor = true else empty_note = true end end
			r.defs[#r.defs + 1] = qi(col.exa) .. ' ' .. typ .. d .. nn
			r.defs0 = r.defs0 or {}; r.defs0[#r.defs0 + 1] = qi(col.exa) .. ' ' .. typ .. nn
		end
	end
	if empty_note then r.nn_dropped = true end
	do local tl = 0; for _, x in ipairs(r.defs) do tl = tl + #x + 2 end
		if tl > ROW_LIMIT - 1000 then r.defs = r.defs0; note('SIZE LIMIT', 'the CREATE TABLE of ' .. r.label .. ' would exceed one output row of 2,000,000 characters - its DEFAULTs are not migrated', true) end end
	-- primary key
	local pk = PK[r]
	if pk and r.pk_name then
		local cols, ok, n = {}, true, 0
		for _ in pairs(pk.cols) do n = n + 1 end
		for i = 1, n do
			local col = r.colmap[pk.cols[i]]
			if not col or not col.exa then ok = false; note('SKIPPED PRIMARY KEY', 'primary key of ' .. r.label .. ' is not migrated because its column ' .. oneline(pk.cols[i] or '') .. ' is not migrated', true) break end
			cols[#cols + 1] = qi(col.exa)
			if (col.m.cls == 'date' or col.m.cls == 'ts' or col.m.cls == 'tsz') and OORMODE ~= 'FAIL' and not r.pk_oor_noted then
				r.pk_oor_noted = true
				note('PRIMARY KEY', 'primary key of ' .. r.label .. ' contains the date/time column ' .. oneline(col.name) .. ': under TEMPORAL_OUT_OF_RANGE = ' .. OORMODE ..
				     ' values outside the Exasol range become ' .. ((OORMODE == 'NULL') and 'NULL' or 'equal to the range limits') .. ' - the key (and foreign keys referencing it) cannot be enabled when such values exist', true)
			end
		end
		if ok and #cols > 0 then
			r.pk_line = 'ALTER TABLE ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' ADD CONSTRAINT ' .. qi(r.pk_name) .. ' PRIMARY KEY (' .. table.concat(cols, ', ') .. ') DISABLE;'
		else
			r.pk_name = nil
		end
	end
	-- IMPORT: plain IMPORT, or INSERT ... SELECT FROM (IMPORT ...) when the table has FLOAT columns (exact mantissa / exponent)
	local tcols, xs = {}, {}
	for _, col in ipairs(r.cols) do
		if col.exa then tcols[#tcols + 1] = qi(col.exa); xs[#xs + 1] = col end
	end
	local alias = '__PBKT__'
	while r.srcnames[alias] do alias = alias .. '_' end
	local function select_of(from)
		if not r.has_flt then
			local srcs = {}
			for _, col in ipairs(xs) do srcs[#srcs + 1] = col.m.src end
			return 'select ' .. table.concat(srcs, ', ') .. ' from ' .. from
		end
		-- exact FLOAT path, compact (STATEMENT size): every level adds only its new columns (select *, ...), short unquoted
		-- aliases, the column name appears once. v = value, x = guarded value (inf / -inf / NaN -> NULL), y = first exponent
		-- estimate (0 for 0 / NULL), z = |x| / 2^y, e = exponent with 53 significant mantissa bits; output m = x / 2^e, e
		local l0, l1, l2, l3, l4, l5 = {}, {}, {}, {}, {}, {}
		for i, col in ipairs(xs) do
			local k = istr(i)
			local v, x, y, z, e = 'v' .. k, 'x' .. k, 'y' .. k, 'z' .. k, 'e' .. k
			if col.m.flt then
				l0[#l0 + 1] = col.m.fv .. ' ' .. v
				l1[#l1 + 1] = 'iff(abs(' .. v .. ')<' .. ssl('inf') .. '::float,' .. v .. ',null)' .. x
				l2[#l2 + 1] = 'nvl(greatest(floor(log(2,abs(nullif(' .. x .. ',0))))-52,' .. E_MIN .. '),0)' .. y
				l3[#l3 + 1] = 'abs(' .. x .. ')/pow(2,' .. y .. ')' .. z
				l4[#l4 + 1] = y .. '+iff(' .. z .. '>=pow(2,53),1,iff(' .. z .. '<pow(2,52) and ' .. y .. '>' .. E_MIN .. ',-1,0))' .. e
				l5[#l5 + 1] = '(' .. x .. '/pow(2,' .. e .. '))::int,' .. e .. '::int'
			else
				l0[#l0 + 1] = col.m.src .. ' ' .. v
				l5[#l5 + 1] = v
			end
		end
		return 'select ' .. table.concat(l5, ',') .. ' from (select *,' .. table.concat(l4, ',') .. ' from (select *,' .. table.concat(l3, ',') ..
		       ' from (select *,' .. table.concat(l2, ',') .. ' from (select *,' .. table.concat(l1, ',') .. ' from (select ' .. table.concat(l0, ', ') .. ' from ' .. from .. ')))))'
	end
	local head, tail
	if r.has_flt then
		local used, hdefs, sel = {}, {}, {}
		for _, col in ipairs(xs) do used[col.exa] = true end
		local function helper(base)
			local h = base
			while used[h] do h = h .. '_' end
			used[h] = true
			return h
		end
		for _, col in ipairs(xs) do
			if col.m.flt then
				local hm, he = helper('__M' .. istr(#hdefs + 1)), helper('__E' .. istr(#hdefs + 2))
				hdefs[#hdefs + 1] = qi(hm) .. ' DECIMAL(17,0)'
				hdefs[#hdefs + 1] = qi(he) .. ' DECIMAL(5,0)'
				sel[#sel + 1] = 'case when ' .. qi(hm) .. ' is null then null else cast(' .. qi(hm) .. ' as double) * power(2, ' .. qi(he) .. ') end'
			else
				hdefs[#hdefs + 1] = qi(col.exa) .. ' ' .. (col.newtyp or col.m.typ)
				sel[#sel + 1] = qi(col.exa)
			end
		end
		head = 'INSERT INTO ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' (' .. table.concat(tcols, ', ') .. ') SELECT ' .. table.concat(sel, ', ') ..
		       ' FROM (IMPORT INTO (' .. table.concat(hdefs, ', ') .. ') FROM JDBC AT ' .. CONN
		tail = ')'
	else
		head = 'IMPORT INTO ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' (' .. table.concat(tcols, ', ') .. ') FROM JDBC AT ' .. CONN
		tail = ''
	end
	local function build(n)
		local stmts, len, maxl, rawmax = {}, #head + #tail + 80, 0, 0
		local froms, how, meth = split_froms(r, n, alias)
		for _, from in ipairs(froms) do
			local raw = select_of(from)
			local q = sl(raw)
			stmts[#stmts + 1] = q
			len = len + #q + 11
			if #q > maxl then maxl = #q end
			if #raw > rawmax then rawmax = #raw end
		end
		return stmts, len, maxl, rawmax, how, meth
	end
	local nt = want_n(r)
	local stmts, len, maxl, rawmax, how, meth, built0 = plan_statements(nt, build, #head + #tail)
	if rawmax >= SIZE_LIMIT then
		note('SIZE LIMIT', 'the longest STATEMENT of the IMPORT of ' .. r.label .. ' is ' .. istr(rawmax) .. ' bytes long; Exasol rejects a STATEMENT of 131072 bytes or more (ETL-1100) - reduce the number of columns or migrate the table in column groups' ..
		     (r.has_flt and ' (the exact FLOAT path needs about 245 bytes plus the name length per FLOAT column, at most about 440 FLOAT columns with 30-character names)' or '') ..
		     '; TEMPORAL_OUT_OF_RANGE = NULL gives shorter date/time expressions', true)
	end
	for _, t in ipairs(parallel_notes(r, nt, #stmts, how, meth, built0)) do note('PARALLEL', t, false) end
	local parts = {}
	for _, s in ipairs(stmts) do parts[#parts + 1] = ' STATEMENT ' .. s end
	r.import_row = head .. table.concat(parts) .. tail .. ';' .. ((r.has_tsz or r.has_ts) and ('  -- requires session ' .. (r.has_tsz and ('TIME_ZONE = ' .. SQ .. 'UTC' .. SQ .. ' and ') or '') .. 'NLS_TIMESTAMP_FORMAT = ' .. SQ .. TSFMT .. SQ .. ' (see above)') or '')
end
do
	local any = false
	for _, r in ipairs(migrated) do if r.nn_dropped then any = true end end
	if any then note('EMPTY STRING', 'Exasol stores an empty string as NULL: NOT NULL is kept only on DECIMAL, BOOLEAN, DATE and TIMESTAMP columns - text, binary-hex, JSON, WKT, vector, TIME and DOUBLE columns are created nullable, and their empty values arrive as NULL (inf / NaN as NULL)', false) end
	for _, r in ipairs(migrated) do if r.nn_oor then note('NOT NULL', 'table ' .. r.label .. ': NOT NULL is not kept on its date/time columns - TEMPORAL_OUT_OF_RANGE = NULL loads values outside the Exasol range as NULL', false) end end
end

do
	local inset, lost = {}, {}
	for _, r in ipairs(migrated) do inset[r.exa_schema .. NL .. r.exa_table] = true end
	local ok, fk = pquery('select CONSTRAINT_SCHEMA, CONSTRAINT_TABLE, CONSTRAINT_NAME, REFERENCED_SCHEMA, REFERENCED_TABLE from EXA_ALL_CONSTRAINT_COLUMNS where CONSTRAINT_TYPE = ' .. sl('FOREIGN KEY') .. ' and ORDINAL_POSITION = 1')
	if ok then
		for i = 1, #fk do
			if inset[fk[i][4] .. NL .. fk[i][5]] and not inset[fk[i][1] .. NL .. fk[i][2]] then
				lost[#lost + 1] = oneline(fk[i][1] .. '.' .. fk[i][2] .. ' (' .. fk[i][3] .. ' -> ' .. fk[i][4] .. '.' .. fk[i][5] .. ')')
			end
		end
	end
	table.sort(lost)
	if #lost > 0 then note('FOREIGN KEYS DROPPED', 'DROP TABLE ... CASCADE CONSTRAINTS removes these foreign keys of Exasol tables that are NOT part of this output (state at generation time) - re-create them afterwards: ' .. table.concat(lost, ', '), true) end
end
-- notes first (they explain what follows): warnings, then notes
for _, n in ipairs(NOTES) do if n:sub(1, 7) == '-- !!! ' then add(n) end end
for _, n in ipairs(NOTES) do if n:sub(1, 7) ~= '-- !!! ' then add(n) end end

if #migrated > 0 then
	add('-- ### SCHEMAS ###')
	local sdone = {}
	for _, r in ipairs(migrated) do
		if not sdone[r.exa_schema] then sdone[r.exa_schema] = true; add('CREATE SCHEMA IF NOT EXISTS ' .. qi(r.exa_schema) .. ';') end
	end

	add('-- ### TABLES (dropped and recreated - re-running replaces the tables) ###')
	for _, r in ipairs(migrated) do
		add('DROP TABLE IF EXISTS ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' CASCADE CONSTRAINTS;')
		add('CREATE TABLE ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' (' .. table.concat(r.defs, ', ') .. ');')
	end

	local pk_lines = {}
	for _, r in ipairs(migrated) do if r.pk_line then pk_lines[#pk_lines + 1] = r.pk_line end end
	if #pk_lines > 0 then add('-- ### PRIMARY KEYS (DISABLED) ###'); for _, l in ipairs(pk_lines) do add(l) end end

	if #FK_OUT > 0 then
		add('-- ### FOREIGN KEYS (DISABLED) ###')
		for _, f in ipairs(FK_OUT) do
			local cc, pc = {}, {}
			for _, p in ipairs(f.pairs) do cc[#cc + 1] = qi(f.cr.colmap[p.ccol].exa); pc[#pc + 1] = qi(f.pr.colmap[p.pcol].exa) end
			add('ALTER TABLE ' .. qi(f.cr.exa_schema) .. '.' .. qi(f.cr.exa_table) .. ' ADD CONSTRAINT ' .. qi(f.exa_name) .. ' FOREIGN KEY (' ..
			    table.concat(cc, ', ') .. ') REFERENCES ' .. qi(f.pr.exa_schema) .. '.' .. qi(f.pr.exa_table) .. ' (' .. table.concat(pc, ', ') .. ') DISABLE;')
		end
	end

	if #COMMENTS > 0 then add('-- ### COMMENTS ###'); for _, c in ipairs(COMMENTS) do add(c[4]) end end

	add('-- ##########################################################################################' .. NL ..
	    '-- !!! IMPORTANT - TIME ZONE AND TIMESTAMP FORMAT !!!' .. NL ..
	    '-- !!! Run the next two ALTER SESSION statements and ALL IMPORT statements below in the SAME session' .. NL ..
	    '-- !!! and in this order. TIMESTAMP_LTZ / TIMESTAMP_TZ values are transferred as UTC and are stored' .. NL ..
	    '-- !!! correctly ONLY while the session TIME_ZONE is ' .. SQ .. 'UTC' .. SQ .. '; timestamps are transferred as text' .. NL ..
	    '-- !!! ' .. SQ .. TSFMT .. SQ .. ' (exact for every year) and need that NLS_TIMESTAMP_FORMAT. If you run an' .. NL ..
	    '-- !!! IMPORT on its own, execute both ALTER SESSION statements first. The original settings are restored at' .. NL ..
	    '-- !!! the end; if the run stops at an error, restore them yourself: ALTER SESSION SET TIME_ZONE = ' .. SQ .. SESSION_TZ .. SQ .. ';' .. NL ..
	    '-- !!! ALTER SESSION SET NLS_TIMESTAMP_FORMAT = ' .. SQ .. SESSION_TSF .. SQ .. ';' .. NL ..
	    '-- ##########################################################################################')
	add('ALTER SESSION SET TIME_ZONE = ' .. sl('UTC') .. ';')
	add('ALTER SESSION SET NLS_TIMESTAMP_FORMAT = ' .. sl(TSFMT) .. ';')
	add('-- ### IMPORTS ###')
	for _, r in ipairs(migrated) do add(r.import_row) end

	-- CONSTRAINT STATE
	if CSTATE ~= 'FORCE_DISABLE' then
		local lines = {}
		for _, r in ipairs(migrated) do
			if r.pk_line then
				if CSTATE == 'FORCE_ENABLE' or r.hybrid then
					lines[#lines + 1] = 'ALTER TABLE ' .. qi(r.exa_schema) .. '.' .. qi(r.exa_table) .. ' MODIFY CONSTRAINT ' .. qi(r.pk_name) .. ' ENABLE;'
				else
					lines[#lines + 1] = '-- ' .. oneline(r.exa_schema) .. '.' .. oneline(r.exa_table) .. ' primary key ' .. oneline(r.pk_name) .. ' stays DISABLED (informational in Snowflake - not enforced)'
				end
			end
		end
		for _, f in ipairs(FK_OUT) do
			if CSTATE == 'FORCE_ENABLE' or (f.cr.hybrid and f.pr.hybrid) then
				lines[#lines + 1] = 'ALTER TABLE ' .. qi(f.cr.exa_schema) .. '.' .. qi(f.cr.exa_table) .. ' MODIFY CONSTRAINT ' .. qi(f.exa_name) .. ' ENABLE;'
			else
				lines[#lines + 1] = '-- ' .. oneline(f.cr.exa_schema) .. '.' .. oneline(f.cr.exa_table) .. ' foreign key ' .. oneline(f.exa_name) .. ' stays DISABLED (informational in Snowflake - not enforced)'
			end
		end
		if #lines > 0 then
			add('-- ### CONSTRAINT STATE - run after the IMPORTs (' .. CSTATE .. ') ###')
			for _, l in ipairs(lines) do add(l) end
		end
	end

	-- DATA VALIDATION (one summary table per target schema in the script schema; per table DELETE + INSERT chunks)
	if G_CHECK then
		local EXPECT = {TABLE_NAME = 'VARCHAR(256) UTF8', METRIC = 'VARCHAR(300) UTF8', EXASOL_METRIC = 'VARCHAR(2000000) UTF8',
		                SNOWFLAKE_METRIC = 'VARCHAR(2000000) UTF8', STATUS = 'VARCHAR(10) ASCII'}
		local OLD_LAYOUT, FOREIGN = {}, {}
		do
			local cols = {}
			local ok, q = pquery('select column_table, column_name, column_type from exa_all_columns where column_schema = ' .. sl(SCRIPT_SCHEMA) ..
			                     ' and right(column_table, 8) = ' .. sl('_MIG_CHK'))
			if ok then
				for i = 1, #q do
					local t = q[i][1]
					cols[t] = cols[t] or {n = 0, bad = false}
					cols[t].n = cols[t].n + 1
					if EXPECT[q[i][2]] ~= q[i][3] then cols[t].bad = true end
					if q[i][2]:sub(-7) == '_METRIC' and q[i][2] ~= 'EXASOL_METRIC' and q[i][2] ~= 'SNOWFLAKE_METRIC' then cols[t].foreign = q[i][2] end
				end
				for t, v in pairs(cols) do
					if v.foreign then FOREIGN[t] = v.foreign elseif v.bad or v.n ~= 5 then OLD_LAYOUT[t] = true end
				end
			end
		end
		local sums_done, sums_list, started = {}, {}, false
		-- summary table name per target schema: the schema name cut to 120 characters, made unique with a suffix
		SUMNAME = {}
		do
			local taken = {}
			for _, r in ipairs(migrated) do
				if not SUMNAME[r.exa_schema] then
					local base = usub(r.exa_schema, 120)
					local nm, n = base, 1
					while taken[nm] do n = n + 1; nm = usub(r.exa_schema, 115) .. '_' .. istr(n) end
					taken[nm] = true
					SUMNAME[r.exa_schema] = nm
				end
			end
		end
		local function fdec(dialect, x)
			-- text m * 2^e of the double x (bit-exact comparison of FLOAT metrics on both sides)
			local e = '(' .. e_expr(x) .. ')'
			if dialect == 'sf' then
				return 'case when ' .. x .. ' is null then null else to_char(cast(case when ' .. x .. ' = 0 then 0 else ' .. x .. ' / power(2, ' .. e .. ') end as number(17,0))) || ' ..
				       ssl(' * 2^') .. ' || to_char(cast(' .. e .. ' as number(5,0))) end'
			end
			return 'case when ' .. x .. ' is null then null else cast(cast(case when ' .. x .. ' = 0 then 0 else ' .. x .. ' / power(2, ' .. e .. ') end as decimal(17,0)) as varchar(40)) || ' ..
			       sl(' * 2^') .. ' || cast(cast(' .. e .. ' as decimal(5,0)) as varchar(10)) end'
		end
		for _, r in ipairs(migrated) do
			if not started then
				started = true
				add('-- ### DATA VALIDATION (CHECK_MIGRATION) - compares source and target metrics; run after the IMPORTs (TIME_ZONE ' .. SQ .. 'UTC' .. SQ .. ' is set again below so that this section can be re-run on its own) ###')
				add('ALTER SESSION SET TIME_ZONE = ' .. sl('UTC') .. ';')
			end
			local sname = SUMNAME[r.exa_schema]
			local summary = qi(SCRIPT_SCHEMA) .. '.' .. qi(sname .. '_MIG_CHK')
			if not sums_done[summary] then
				sums_done[summary] = true
				sums_list[#sums_list + 1] = summary
				if FOREIGN[sname .. '_MIG_CHK'] then
					add('-- !!! CHECK SUMMARY: the summary table ' .. oneline(SCRIPT_SCHEMA) .. '.' .. oneline(sname .. '_MIG_CHK') .. ' belongs to another migration script (column ' .. FOREIGN[sname .. '_MIG_CHK'] .. ') and is not replaced - the CHECK INSERTs into it fail; use another TARGET_SCHEMA or drop that table')
				elseif OLD_LAYOUT[sname .. '_MIG_CHK'] then
					add('-- the summary table ' .. oneline(summary) .. ' has the layout of an older release and is replaced')
					add('DROP TABLE IF EXISTS ' .. summary .. ';')
				end
				add('CREATE TABLE IF NOT EXISTS ' .. summary .. ' ("TABLE_NAME" VARCHAR(256) UTF8, "METRIC" VARCHAR(300) UTF8, "EXASOL_METRIC" VARCHAR(2000000) UTF8, "SNOWFLAKE_METRIC" VARCHAR(2000000) UTF8, "STATUS" VARCHAR(10) ASCII);')
			end
			local tkey = r.exa_table
			local tref = qi(r.exa_schema) .. '.' .. qi(r.exa_table)
			add('DELETE FROM ' .. summary .. ' WHERE "TABLE_NAME" = ' .. sl(tkey) .. ';')
			add('INSERT INTO ' .. summary .. ' VALUES (' .. sl(tkey) .. ', ' .. sl('CHECK') .. ', NULL, NULL, ' .. sl('INCOMPLETE') .. ');')
			-- metrics: {name, Exasol expression, Snowflake expression (text), Exasol type the Snowflake text is normalised to}
			local D0 = 'decimal(36,0)'
			local M = {{'ROW_CNT', 'cast(count(*) as decimal(36,0))', 'to_char(count(*))', D0}}
			if not r.hybrid then
				M[#M + 1] = {'ROW_CNT_CATALOG', 'cast(count(*) as decimal(36,0))', '(select to_char(max(row_count)) from ' .. qs(r.db) .. '.information_schema.tables where table_schema = ' ..
				             ssl(r.sch) .. ' and table_name = ' .. ssl(r.tn) .. ')', D0}
			end
			local DT9 = 'YYYY-MM-DD HH24:MI:SS.FF9'
			for _, col in ipairs(r.cols) do
				local m = col.m
				if col.exa then
					local e = qi(col.exa)
					local p = m.src
					local vc = (col.newtyp or m.typ):sub(1, 7) == 'VARCHAR'
					local pn = vc and ('nullif(' .. p .. ', ' .. ssl('') .. ')') or p
					M[#M + 1] = {col.exa .. '_NULLS', 'cast(count(case when ' .. e .. ' is null then 1 end) as decimal(36,0))', 'to_char(count(case when (' .. pn .. ') is null then 1 end))', D0}
					if m.distinct then
						M[#M + 1] = {col.exa .. '_DISTINCT', 'cast(count(distinct ' .. e .. ') as decimal(36,0))', 'to_char(count(distinct ' .. (m.raw or m.chkv or p) .. '))', D0}
					end
					if m.cls == 'dec' and m.exact then
						local t = 'decimal(36,' .. istr(m.s) .. ')'
						local st = 'number(38,' .. istr(m.s) .. ')'
						M[#M + 1] = {col.exa .. '_MIN', 'cast(min(' .. e .. ') as ' .. t .. ')', 'to_char(cast(min(' .. m.raw .. ') as ' .. st .. '))', t}
						M[#M + 1] = {col.exa .. '_MAX', 'cast(max(' .. e .. ') as ' .. t .. ')', 'to_char(cast(max(' .. m.raw .. ') as ' .. st .. '))', t}
						if (col.np or 38) <= 26 then M[#M + 1] = {col.exa .. '_SUM', 'cast(sum(' .. e .. ') as ' .. t .. ')', 'to_char(cast(sum(' .. m.raw .. ') as ' .. st .. '))', t} end
					end
					if m.capped then
						M[#M + 1] = {col.exa .. '_ROUNDED', 'cast(0 as decimal(36,0))', 'to_char(count(case when ' .. qs(col.name) .. ' <> round(' .. qs(col.name) .. ', 35) then 1 end))', D0}
					end
					if m.cls == 'date' then
						M[#M + 1] = {col.exa .. '_MIN', 'to_char(min(' .. e .. '), ' .. sl('YYYY-MM-DD') .. ')', 'to_char(min(' .. p .. '), ' .. ssl('YYYY-MM-DD') .. ')'}
						M[#M + 1] = {col.exa .. '_MAX', 'to_char(max(' .. e .. '), ' .. sl('YYYY-MM-DD') .. ')', 'to_char(max(' .. p .. '), ' .. ssl('YYYY-MM-DD') .. ')'}
					elseif m.cls == 'ts' or m.cls == 'tsz' then
						local sfx = (m.cls == 'tsz') and '_UTC' or ''
						M[#M + 1] = {col.exa .. '_MIN' .. sfx, 'to_char(min(' .. e .. '), ' .. sl(DT9) .. ')', 'to_char(min(' .. m.chkv .. '), ' .. ssl(DT9) .. ')'}
						M[#M + 1] = {col.exa .. '_MAX' .. sfx, 'to_char(max(' .. e .. '), ' .. sl(DT9) .. ')', 'to_char(max(' .. m.chkv .. '), ' .. ssl(DT9) .. ')'}
					end
					if m.flt then
						M[#M + 1] = {col.exa .. '_MIN', fdec('exa', 'min(' .. e .. ')'), fdec('sf', 'min(' .. m.g .. ')')}
						M[#M + 1] = {col.exa .. '_MAX', fdec('exa', 'max(' .. e .. ')'), fdec('sf', 'max(' .. m.g .. ')')}
					end
					if vc then
						M[#M + 1] = {col.exa .. '_MINLEN', 'cast(min(length(' .. e .. ')) as decimal(36,0))', 'to_char(min(length(' .. pn .. ')))', D0}
						M[#M + 1] = {col.exa .. '_MAXLEN', 'cast(max(length(' .. e .. ')) as decimal(36,0))', 'to_char(max(length(' .. pn .. ')))', D0}
					end
				end
			end
			-- chunks: at most 250 metrics and about 90,000 bytes per remote statement
			local chunk, size = {}, 0
			local function flush()
				if #chunk == 0 then return end
				local ex, px, en, ec, pc = {}, {}, {}, {}, {}
				for i, mm in ipairs(chunk) do
					local a = '"M' .. istr(i) .. '"'
					ex[#ex + 1] = mm[2] .. ' as ' .. a
					px[#px + 1] = 'cast(' .. mm[3] .. ' as varchar(1000)) as M' .. istr(i)
					en[#en + 1] = 'when ' .. istr(i) .. ' then ' .. sl(mm[1])
					ec[#ec + 1] = 'when ' .. istr(i) .. ' then cast(e.' .. a .. ' as varchar(2000000))'
					pc[#pc + 1] = 'when ' .. istr(i) .. ' then ' .. (mm[4] and ('cast(cast(p.' .. a .. ' as ' .. mm[4] .. ') as varchar(2000000))') or ('cast(p.' .. a .. ' as varchar(2000000))'))
				end
				local ssel = 'select ' .. table.concat(px, ', ') .. ' from ' .. r.src
				add('INSERT INTO ' .. summary .. ' ("TABLE_NAME", "METRIC", "EXASOL_METRIC", "SNOWFLAKE_METRIC", "STATUS") select ' .. sl(tkey) ..
				    ', v.metric, v.ev, v.pv, case when coalesce(v.ev, ' .. sl('~NULL~') .. ') = coalesce(v.pv, ' .. sl('~NULL~') .. ') then ' .. sl('OK') .. ' else ' .. sl('DEVIATION') .. ' end' ..
				    ' from (select case k.i ' .. table.concat(en, ' ') .. ' end as metric, case k.i ' .. table.concat(ec, ' ') .. ' end as ev, case k.i ' .. table.concat(pc, ' ') .. ' end as pv' ..
				    ' from (select ' .. table.concat(ex, ', ') .. ' from ' .. tref .. ') e' ..
				    ' cross join (select * from (import from jdbc at ' .. CONN .. ' statement ' .. sl(ssel) .. ')) p' ..
				    ' cross join (select level as i from sys.dual connect by level <= ' .. istr(#chunk) .. ') k) v;')
				chunk, size = {}, 0
			end
			for _, mm in ipairs(M) do
				local s = #mm[2] + #mm[3] + 2 * #mm[1] + 160
				if #chunk >= 250 or size + s > 90000 then flush() end
				chunk[#chunk + 1] = mm; size = size + s
			end
			flush()
			-- the marker is removed only when every metric row arrived (a failed chunk leaves the table INCOMPLETE)
			add('DELETE FROM ' .. summary .. ' WHERE "TABLE_NAME" = ' .. sl(tkey) .. ' AND "METRIC" = ' .. sl('CHECK') .. ' AND "STATUS" = ' .. sl('INCOMPLETE') ..
			    ' AND (SELECT COUNT(*) FROM ' .. summary .. ' WHERE "TABLE_NAME" = ' .. sl(tkey) .. ' AND "METRIC" <> ' .. sl('CHECK') .. ') = ' .. istr(#M) .. ';')
		end
		for _, summary in ipairs(sums_list) do
			add('-- review the result with - select * from ' .. oneline(summary) .. ' where "STATUS" in (' .. sl('INCOMPLETE') .. ', ' .. sl('DEVIATION') .. ') order by "TABLE_NAME", "METRIC";')
		end
	end

	add('-- restore the time zone and the timestamp format of the session that generated this script')
	add('ALTER SESSION SET TIME_ZONE = ' .. sl(SESSION_TZ) .. ';')
	add('ALTER SESSION SET NLS_TIMESTAMP_FORMAT = ' .. sl(SESSION_TSF) .. ';')
end

-------------------------------------------------------------------------------------------------------------
-- VIEW review section (Snowflake definitions as comments)
-------------------------------------------------------------------------------------------------------------
if #VIEWS > 0 then
	add(G_VIEWS and '-- ### VIEWS (Snowflake definitions - commented out, review and adapt to Exasol SQL manually) ###'
	    or '-- ### DEFINITIONS OF MIGRATED DYNAMIC TABLES / MATERIALIZED VIEWS (Snowflake SQL - commented out, for reference) ###')
	for _, v in ipairs(VIEWS) do
		local head
		if v.kind == 'MV' then head = 'MATERIALIZED VIEW ' .. v.label .. ((v.mv.rel and v.mv.rel.migrate) and ' (migrated as a table: snapshot, not refreshed)' or ' (not migrated - set MIGRATE_MATERIALIZED_VIEWS = true to copy its content)')
		elseif v.kind == 'DYN' then head = 'DYNAMIC TABLE ' .. v.label .. (v.rel.migrate and ' (migrated as a table: snapshot, refresh not migrated)' or ' (not migrated - see the notes)')
		else head = (v.secure and 'SECURE VIEW ' or 'VIEW ') .. v.label end
		local extra = ''
		if v.comment and v.comment ~= '' then extra = NL .. '-- comment - ' .. cmt(usub(v.comment, 100000)) end
		local def = v.def
		if def == nil then
			add('-- ' .. cmt(head) .. extra .. NL .. '-- (definition not available: secure view or not owner)')
		else
			def = cmt(def)
			local room = ROW_LIMIT - ulen(head) - ulen(extra) - 100
			if ulen(def) > room then
				def = usub(def, math.max(room, 0))
				local changed = true
				while changed do
					changed = false
					for _, tl in ipairs({NL .. '--', NL .. '-', NL}) do
						if def:sub(-#tl) == tl then def = def:sub(1, #def - #tl); changed = true end
					end
				end
				def = def .. NL .. '-- (definition truncated)'
			end
			add('-- ' .. cmt(head) .. extra .. NL .. '-- ' .. def)
		end
	end
end

-- EXAplus replaces &name in statements (DEFINE) unless SET DEFINE OFF is run first
for i = 4, #OUT do
	local row = OUT[i][1]
	if row:sub(1, 2) ~= '--' and row:find('&', 1, true) then
		table.insert(OUT, 4, {'-- !!! EXAPLUS: some statements contain the character & - in EXAplus run SET DEFINE OFF; before this script, otherwise & starts a substitution variable and the text is changed'})
		break
	end
end

if #live_dbs() == 0 then add('-- no database could be read (see the SKIPPED DATABASE notes)')
elseif #RELS == 0 and #VIEWS > 0 then add('-- no table matched: the filters matched only views' .. (G_VIEWS and ' (see the VIEWS section)' or ''))
elseif #RELS == 0 then add('-- no table matched DB_FILTER / SCHEMA_FILTER / TABLE_FILTER (Snowflake stores unquoted names in upper case)')
elseif #migrated == 0 then add('-- no table is migrated: see the notes' .. (G_VIEWS and ' and the VIEWS section' or '')) end
-- safety net: a row longer than the output column would end the session without any output
for i = 1, #OUT do
	local row = OUT[i][1]
	if #row > 1990000 and ulen(row) > 1990000 then
		OUT[i] = {'-- !!! SIZE LIMIT: a generated row of ' .. istr(ulen(row)) .. ' characters exceeds the output limit of 2,000,000 characters and is omitted; it starts with: ' .. oneline(usub(row, 200))}
	end
end
exit(OUT, 'SQL_TEXT VARCHAR(2000000)')
/


-- ===================================================================================================
-- CONNECTION SETUP
-- ===================================================================================================
-- Prerequisites
--   * Snowflake must be reachable from this Exasol database (outbound HTTPS to <account>.snowflakecomputing.com).
--   * The connection role must be able to read all tables to migrate (USAGE on warehouse, databases and schemas, SELECT on
--     the tables). Row access policies filter rows and masking policies mask values silently - use a role that the
--     policies exempt (the output names every affected table and column).
--   * Snowflake JDBC driver 4.x (verified with snowflake-jdbc 4.4.1).

-- JDBC driver (install once in BucketFS - the driver jar and its settings.cfg)
--   * https://mvnrepository.com/artifact/net.snowflake/snowflake-jdbc
--   * settings.cfg - DRIVERNAME=SNOWFLAKE, PREFIX=jdbc:snowflake:, NOSECURITY=YES, FETCHSIZE=100000, INSERTSIZE=-1 and the
--     main class DRIVERMAIN=net.snowflake.client.api.driver.SnowflakeDriver (4.x; the old class
--     net.snowflake.client.jdbc.SnowflakeDriver is still contained in 4.4.1)
--   * Driver setup guide - https://docs.exasol.com/db/latest/loading_data/connect_sources/snowflake.htm
--   * JDBC parameters - https://docs.snowflake.com/en/developer-guide/jdbc/jdbc-parameters

-- Required URL parameters: JDBC_QUERY_RESULT_FORMAT (see "Result format" below), QUOTED_IDENTIFIERS_IGNORE_CASE=false
-- (otherwise quoted lower-case names resolve to other objects - the generator stops), warehouse=<warehouse> (runs the
-- IMPORT queries) and db=<database> (a database the role can use; the metadata of every database matched by DB_FILTER
-- is read with three-part names). The & characters of the URL need SET DEFINE OFF; in EXAplus.

-- Result format (the examples below use ARROW):
--   * ARROW (recommended, faster): JDBC_QUERY_RESULT_FORMAT=ARROW plus, once, the Exasol database parameter
--     -etlJdbcJavaEnv=--add-opens=java.base/java.nio=ALL-UNNAMED (next section). Without it the IMPORT fails inside the
--     Exasol JVM (ExceptionInInitializerError in Arrow's UnsafeAllocationManager).
--   * JSON: JDBC_QUERY_RESULT_FORMAT=JSON - works without any database change.
--   Both formats deliver the same values.

-- Database parameter for ARROW - once, on a cluster node as root or as a member of the group exadbadm (e.g. after
-- c4 connect -i <play_id> -s cos). <db> = name of the database (confd_client db_list). The database is down between
-- db_stop and db_start.
--   confd_client db_info db_name: <db>
--       the line "params" lists the current extra parameters, e.g. -etlCheckCertsDefault=0 -etlJdbcJavaEnv=-Xmx2048M
--   confd_client db_stop db_name: <db>
--   confd_client db_configure db_name: <db> params: ['']
--   confd_client db_configure db_name: <db> params_add: '[-etlCheckCertsDefault=0 -etlJdbcJavaEnv=-Xmx2048M:;--add-opens=java.base/java.nio=ALL-UNNAMED]'
--   confd_client db_info db_name: <db>
--   confd_client db_start db_name: <db>
-- params: [''] empties the list and params_add sets it again - write ALL current parameters into params_add. Rules:
--   * the list is separated by spaces, so a value must not contain a space (the rest would become an unknown database
--     parameter and the database would not start);
--   * only one -etlJdbcJavaEnv entry counts (the last one): several Java options go into one entry, separated by :;
--     (as -Xmx2048M:;--add-opens=... above); without other Java options: -etlJdbcJavaEnv=--add-opens=java.base/java.nio=ALL-UNNAMED;
--   * --add-opens is written with two hyphens.
-- To remove the parameter again: the same steps, with the list without :;--add-opens=java.base/java.nio=ALL-UNNAMED.

-- 1) Programmatic access token (PAT) - USER = the Snowflake user, IDENTIFIED BY = the token
CREATE OR REPLACE CONNECTION SNOWFLAKE_JDBC
    TO 'jdbc:snowflake://<myorganization>-<myaccount>.snowflakecomputing.com/?warehouse=<my_warehouse>&db=<my_database>&role=<my_role>&JDBC_QUERY_RESULT_FORMAT=ARROW&QUOTED_IDENTIFIERS_IGNORE_CASE=false&CLIENT_SESSION_KEEP_ALIVE=true'
    USER '<user>'
    IDENTIFIED BY '<programmatic_access_token>';
SELECT * FROM (IMPORT FROM JDBC AT SNOWFLAKE_JDBC STATEMENT 'select ''Connection works'' as connection_status');

-- 2) Key-pair authentication - add authenticator=SNOWFLAKE_JWT and private_key_file=<path of the unencrypted .p8 key file
--    as the JDBC driver sees BucketFS: /exa/data/bucketfs/<bucketfs service>/.dest/<bucket>/<file>, NOT /buckets/...>;
--    IDENTIFIED BY is then not used (the path form is verified - the driver reads the file; the login itself depends on
--    the public key registered for the Snowflake user)
CREATE OR REPLACE CONNECTION SNOWFLAKE_JDBC_KEYPAIR
    TO 'jdbc:snowflake://<myorganization>-<myaccount>.snowflakecomputing.com/?warehouse=<my_warehouse>&db=<my_database>&role=<my_role>&JDBC_QUERY_RESULT_FORMAT=ARROW&QUOTED_IDENTIFIERS_IGNORE_CASE=false&authenticator=SNOWFLAKE_JWT&private_key_file=/exa/data/bucketfs/bfsdefault/.dest/default/rsa_key.p8'
    USER '<user>'
    IDENTIFIED BY '';
SELECT * FROM (IMPORT FROM JDBC AT SNOWFLAKE_JDBC_KEYPAIR STATEMENT 'select ''Connection works'' as connection_status');

-- ===================================================================================================
-- GENERATE THE MIGRATION STATEMENTS (recommended defaults shown)
-- ===================================================================================================
EXECUTE SCRIPT DATABASE_MIGRATION.SNOWFLAKE_TO_EXASOL(
    'SNOWFLAKE_JDBC',   -- CONNECTION_NAME: name of the JDBC connection created above
    true,               -- IDENTIFIER_CASE_INSENSITIVE: true (recommended) => fold all identifiers to UPPER case; false => keep them as in Snowflake (quoted)
    'MY_DATABASE',      -- DB_FILTER: database name(s) or LIKE pattern(s), comma separated, e.g. 'SALES', 'DB1, DB2', 'DWH%'; '%' = every database the role can see, incl. shares such as SNOWFLAKE_SAMPLE_DATA - name them explicitly
    '%',                -- SCHEMA_FILTER: schema name(s) or LIKE pattern(s), e.g. 'PUBLIC', 'SALES%', '%' (all; INFORMATION_SCHEMA is always excluded; case-sensitive, unquoted names are upper case)
    '%',                -- TABLE_FILTER: table name(s) or LIKE pattern(s), e.g. 'ORDERS', 'FACT%', '%' (all; '_' and '%' are wildcards)
    '',                 -- TARGET_SCHEMA: Exasol target schema; '' (recommended) => use the source schema name (see FLATTEN_DB_TO_SCHEMA); '"MySchema"' => this exact name (no upper-casing); at most 128 characters
    false,              -- FLATTEN_DB_TO_SCHEMA: false (recommended) => Exasol schema = <schema>; true => <database>_<schema> (several databases at once)
    'AUTO',             -- PARALLEL_STATEMENTS: 'AUTO' (recommended; per table ceil(sqrt(rows / 25000)), 2..VCPU/2 (4..64), at most 8 per Exasol node and at most max(8, ceil(rows / 15000000)), a HASH split at most 8, then, from the node count on, the nearest multiple of the Exasol nodes within these limits), a number >= 1 (no per-table sizing), or 1 = one STATEMENT per table. Do not write to the source during the load
    250000,             -- PARALLEL_MIN_ROWS: tables with fewer rows are read with one STATEMENT (default 250000); 0 => split every table
    'FORCE_DISABLE',    -- CONSTRAINT_STATE: 'FORCE_DISABLE' (recommended; keys stay metadata for BI tools), 'SET_AS_SOURCE' (enable the enforced keys of hybrid tables) or 'FORCE_ENABLE' (Exasol validates all keys)
    true,               -- GENERATE_COMMENTS: true (recommended) => migrate the comments of schemas, tables and columns
    true,               -- GENERATE_VIEWS: true => list views, materialized views and dynamic tables with their Snowflake SQL as a commented manual-review section
    false,              -- MIGRATE_MATERIALIZED_VIEWS: false (default) => materialized views are only listed; true => migrate their rows as tables (a snapshot - Exasol does not refresh them)
    'CAP',              -- DECIMAL_OVERFLOW: 'CAP' (recommended; NUMBER(p > 36, s) -> DECIMAL(36, s), a scale above 35 is rounded to 35; larger values fail loudly), 'DOUBLE' (nearest double, about 15 digits) or 'VARCHAR' (lossless text)
    true,               -- NUMBER_FAST_RAW: true (recommended, fastest) => read NUMBER raw, a scale-0 value outside the 64-bit integer range (|x| > 9,223,372,036,854,775,807) fails loudly; false => exact text for precision > 18
    'HEX',              -- BINARY_HANDLING: 'HEX' (recommended; BINARY as hex text) or 'SKIP' (binary columns are not migrated)
    false,              -- TRUNCATE_LONG_STRINGS: false (recommended) => the IMPORT fails on a value > 2,000,000 characters; true => cut such values (JSON / WKT may become invalid)
    'FAIL',             -- TEMPORAL_OUT_OF_RANGE: 'FAIL' (recommended; the IMPORT fails on a date/time value outside 0001-01-01 .. 9999-12-31 / LTZ and TZ 0001-01-02 .. 9999-12-30 UTC), 'NULL' (load NULL) or 'CLAMP' (clamp to that range)
    false               -- CHECK_MIGRATION: true => also generate the data validation (summary table <schema>_MIG_CHK in the script schema)
);
