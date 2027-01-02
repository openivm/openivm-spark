/*
 * Top-of-grammar ANTLR4 file for the OpenIVM Spark extension.
 *
 * Adds these productions to Spark's surface SQL:
 *
 *   CREATE [OR REPLACE] MATERIALIZED VIEW <multipart_identifier>
 *     [USING <provider>] [<table_clauses>] [CLUSTER BY (<cols>)] [REFRESH POLICY <policy>]
 *     [VALIDATE ONLY] AS <query>
 *
 *   CREATE OR REFRESH MATERIALIZED VIEW <multipart_identifier> [<table_clauses>] [FULL] AS <query>
 *
 *   REFRESH MATERIALIZED VIEW <multipart_identifier>
 *     [EXPECT QUERY HASH '<32-hex>' [EXPECT TABLE ID '<uuid>'] IF EXISTS]
 *
 *   ALTER MATERIALIZED VIEW <multipart_identifier>
 *     ADVANCE SOURCE VERSIONS (<source>=<version> [, ...])
 *
 *   ALTER MATERIALIZED VIEW <multipart_identifier> SET REFRESH POLICY <policy>
 *
 *   ALTER MATERIALIZED VIEW <multipart_identifier> RESUME INPUTS FROM CURRENT SNAPSHOT
 *
 *   DROP MATERIALIZED VIEW [IF EXISTS] <multipart_identifier> [RESTRICT | CASCADE]
 *
 *   VERIFY MATERIALIZED VIEW <multipart_identifier> [AT REFRESH '<refresh-id>']
 *
 *   EXPLAIN CREATE MATERIALIZED VIEW ... AS <query>       (dry-run verdict)
 *
 *   SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ... AS <query>  (dry-run SQL)
 *
 *   SHOW OPENIVM REFRESH PROFILE
 *
 *   SHOW OPENIVM QUERY LOG
 *
 *   WAIT FOR PUBLICATIONS
 *
 *   OPENIVM INSIGHTS BEGIN REQUEST '<request-id>' RUN '<run-id>' NODE '<dbt-node-id>'
 *     [MATERIALIZATION '<value>' TARGET '<relation>']
 *
 *   SHOW OPENIVM INSIGHTS FOR REQUEST '<request-id>' AFTER <sequence> LIMIT <max-events>
 *
 *   OPENIVM INSIGHTS END REQUEST '<request-id>' STATUS SUCCEEDED
 *   OPENIVM INSIGHTS END REQUEST '<request-id>' STATUS FAILED
 *     [ERROR_CLASS '<safe-class>' ERROR_CODE '<safe-code>']
 *
 *   OPENIVM INSIGHTS ANNOTATE MATERIALIZED VIEW QUERY HASH
 *     TARGET '<relation>' OLD '<old-hash>' NEW '<new-hash>'
 *     POLICY '<policy>' DECISION '<decision>' REASON '<reason>'
 *
 *   OPENIVM INSIGHTS RELEASE REQUEST '<request-id>'
 *
 *   CREATE STREAMING TABLE [IF NOT EXISTS] <multipart_identifier>
 *     [USING <provider>] [LOCATION '<path>']
 *     [PARTITIONED BY (<cols>)] [TBLPROPERTIES (...)] [OPTIONS (...)]
 *     AS <query>
 *
 *   SHOW STREAMING TABLES [IN <namespace>]
 *
 *   ALTER STREAMING TABLE <multipart_identifier> STOP
 *
 *   DROP STREAMING TABLE [IF EXISTS] <multipart_identifier>
 *
 * The grammar is invoked only when `IvmParser.parsePlan` sees a statement
 * whose head matches one of the forms above; otherwise the input is
 * delegated to Spark's own parser unchanged.
 *
 * Notes:
 *
 *  - `query` is captured as raw text (the `.+?` token pattern) and re-parsed
 *    via Spark's `ParserInterface.parseQuery(...)`. This means we automatically
 *    support every query construct Spark 3.5 can parse — including future
 *    additions — without re-stating Spark's full grammar here.
 *
 *  - Identifiers follow Spark's convention: dotted-multipart with optional
 *    backtick quoting per part. We deliberately do NOT support double-quoted
 *    identifiers (that's DuckDB syntax) — Spark backticks are the canonical
 *    quoting style.
 *
 *  - The reserved word `MATERIALIZED` does not exist in Spark 3.5's
 *    `SqlBaseParser.g4` (verified by RESEARCH.md §6.2), so introducing it as
 *    a keyword in this grammar has zero collision risk.
 */
grammar IvmSqlBase;

ivmStatement
    : ( explainCreateMaterializedView
      | showRefreshSql
      | createMaterializedView
      | refreshMaterializedView
      | setMaterializedViewRefreshPolicy
      | advanceMaterializedViewSourceVersions
      | resumeMaterializedViewInputs
      | dropMaterializedView
      | verifyMaterializedView
      | showOpenivmRefreshEligibility
      | showOpenivmRefreshProfile
      | showOpenivmQueryLog
      | waitForPublications
      | beginOpenivmInsightsRequest
      | scopedInsightsStatement
      | showOpenivmInsights
      | endOpenivmInsightsRequest
      | annotateOpenivmMvQueryHash
      | releaseOpenivmInsightsRequest
      | createStreamingTable
      | showStreamingTables
      | stopStreamingTable
      | dropStreamingTable
      )
      SEMICOLON* EOF
    ;

createMaterializedView
    : CREATE (OR (REPLACE | refreshing=REFRESH))? MATERIALIZED VIEW (IF NOT EXISTS)? multipartIdentifier
      (USING tableProvider=identifier)?
      (TBLPROPERTIES tableProperties)?
      partitionedClause?
      clusterByClause?
      refreshPolicyClause?
      fullRecompute=FULL?
      validationOnlyClause?
      AS queryBody
    ;

validationOnlyClause
    : VALIDATE ONLY
    ;

refreshPolicyClause
    : REFRESH POLICY (AUTO | FULL | INCREMENTAL STRICT?)
    ;

setMaterializedViewRefreshPolicy
    : ALTER MATERIALIZED VIEW multipartIdentifier SET refreshPolicyClause
    ;

partitionedClause
    : PARTITIONED BY '(' multipartIdentifier (',' multipartIdentifier)* ')'
    ;

clusterByClause
    : CLUSTER BY '(' multipartIdentifier (',' multipartIdentifier)* ')'
    ;

explainCreateMaterializedView
    : EXPLAIN createMaterializedView
    ;

showRefreshSql
    : SHOW REFRESH SQL FOR createMaterializedView
    ;

refreshMaterializedView
    : REFRESH MATERIALIZED VIEW multipartIdentifier fullRecompute=FULL?
      (EXPECT QUERY HASH expectedQueryHash=STRING (EXPECT TABLE ID expectedTableId=STRING)? IF EXISTS)?
    ;

advanceMaterializedViewSourceVersions
    : ALTER MATERIALIZED VIEW multipartIdentifier
      ADVANCE SOURCE VERSIONS '(' sourceVersionEntry (',' sourceVersionEntry)* ')'
    ;

sourceVersionEntry
    : multipartIdentifier EQ INTEGER_VALUE
    ;

resumeMaterializedViewInputs
    : ALTER MATERIALIZED VIEW multipartIdentifier RESUME INPUTS FROM CURRENT SNAPSHOT
    ;

dropMaterializedView
    : DROP MATERIALIZED VIEW (IF EXISTS)? multipartIdentifier (RESTRICT | CASCADE)?
    ;

verifyMaterializedView
    : VERIFY MATERIALIZED VIEW multipartIdentifier (AT REFRESH refreshId=STRING)?
    ;

showOpenivmRefreshEligibility
    : SHOW OPENIVM REFRESH ELIGIBILITY multipartIdentifier EXPECT QUERY HASH expectedQueryHash=STRING
    ;

showOpenivmRefreshProfile
    : SHOW OPENIVM REFRESH PROFILE
    ;

showOpenivmQueryLog
    : SHOW OPENIVM QUERY LOG
    ;

waitForPublications
    : WAIT FOR PUBLICATIONS
    ;

beginOpenivmInsightsRequest
    : OPENIVM INSIGHTS BEGIN REQUEST requestId=STRING RUN runId=STRING NODE dbtNodeId=STRING
      (MATERIALIZATION materialization=STRING TARGET targetRelation=STRING)? DETACHED?
    ;

scopedInsightsStatement
    : OPENIVM INSIGHTS FOR REQUEST requestId=STRING managedInsightsStatement
    ;

managedInsightsStatement
    : createMaterializedView | refreshMaterializedView | dropMaterializedView
    | verifyMaterializedView | showOpenivmRefreshEligibility | setMaterializedViewRefreshPolicy
    | advanceMaterializedViewSourceVersions | resumeMaterializedViewInputs | annotateOpenivmMvQueryHash
    ;

showOpenivmInsights
    : SHOW OPENIVM INSIGHTS FOR REQUEST requestId=STRING AFTER afterSequence=INTEGER_VALUE
      LIMIT maxEvents=INTEGER_VALUE
    ;

endOpenivmInsightsRequest
    : OPENIVM INSIGHTS END REQUEST requestId=STRING STATUS
      (SUCCEEDED | FAILED (ERROR_CLASS errorClass=STRING ERROR_CODE errorCode=STRING)?)
    ;

annotateOpenivmMvQueryHash
    : OPENIVM INSIGHTS ANNOTATE MATERIALIZED VIEW QUERY HASH
      TARGET targetRelation=STRING OLD oldQueryHash=STRING NEW newQueryHash=STRING
      POLICY policy=STRING DECISION decision=STRING REASON reason=STRING
      (FOR REQUEST requestId=STRING)?
    ;

releaseOpenivmInsightsRequest
    : OPENIVM INSIGHTS RELEASE REQUEST requestId=STRING
    ;

createStreamingTable
    : CREATE STREAMING TABLE (IF NOT EXISTS)? multipartIdentifier
      streamingTableClause*
      AS queryBody
    ;

streamingTableClause
    : USING identifier
    | LOCATION STRING
    | PARTITIONED BY '(' multipartIdentifier (',' multipartIdentifier)* ')'
    | clusterByClause
    | TBLPROPERTIES tableProperties
    | OPTIONS tableProperties
    ;

showStreamingTables
    : SHOW STREAMING TABLES (IN multipartIdentifier)? (LIKE STRING)?
    ;

stopStreamingTable
    : ALTER STREAMING TABLE multipartIdentifier STOP
    ;

dropStreamingTable
    : DROP STREAMING TABLE (IF EXISTS)? multipartIdentifier
    ;

queryBody
    : .+?
    ;

tableProperties
    : '(' tableProperty (',' tableProperty)* ')'
    ;

tableProperty
    : key=propertyKey EQ? value=propertyValue
    ;

propertyKey
    : identifier ( '.' identifier )*
    | STRING
    ;

propertyValue
    : INTEGER_VALUE
    | DECIMAL_VALUE
    | BOOLEAN_VALUE
    | STRING
    ;

multipartIdentifier
    : identifier ('.' identifier)*
    ;

identifier
    : IDENTIFIER
    | BACKQUOTED_IDENTIFIER
    | nonReserved
    ;

nonReserved
    : IF | NOT | EXISTS | USING | PARTITIONED | TBLPROPERTIES
    | AS  | BY  | DROP   | REFRESH | SHOW | OPENIVM | PROFILE
    | QUERY | EXPECT | LOG | EXPLAIN | CLUSTER | SQL | FOR | ALTER | ADVANCE
    | SOURCE | VERSIONS | STREAMING | TABLE | TABLES | LOCATION | OPTIONS | IN | STOP | LIKE
    | DETACHED | INSIGHTS | BEGIN | REQUEST | RUN | NODE | AFTER | LIMIT | END | STATUS | SUCCEEDED | FAILED | RELEASE
    | MATERIALIZATION | TARGET | ERROR_CLASS | ERROR_CODE | ANNOTATE | HASH | OLD | NEW | POLICY | DECISION | REASON
    | ELIGIBILITY | ID | SET | AUTO | FULL | INCREMENTAL | STRICT | OR | REPLACE | VERIFY | AT
    | RESUME | INPUTS | FROM | CURRENT | SNAPSHOT | WAIT | PUBLICATIONS | VALIDATE | ONLY | RESTRICT | CASCADE
    ;

CREATE        : [Cc][Rr][Ee][Aa][Tt][Ee];
OR            : [Oo][Rr];
REPLACE       : [Rr][Ee][Pp][Ll][Aa][Cc][Ee];
MATERIALIZED  : [Mm][Aa][Tt][Ee][Rr][Ii][Aa][Ll][Ii][Zz][Ee][Dd];
VIEW          : [Vv][Ii][Ee][Ww];
REFRESH       : [Rr][Ee][Ff][Rr][Ee][Ss][Hh];
ALTER         : [Aa][Ll][Tt][Ee][Rr];
SET           : [Ss][Ee][Tt];
AUTO          : [Aa][Uu][Tt][Oo];
FULL          : [Ff][Uu][Ll][Ll];
INCREMENTAL   : [Ii][Nn][Cc][Rr][Ee][Mm][Ee][Nn][Tt][Aa][Ll];
STRICT        : [Ss][Tt][Rr][Ii][Cc][Tt];
ADVANCE       : [Aa][Dd][Vv][Aa][Nn][Cc][Ee];
SOURCE        : [Ss][Oo][Uu][Rr][Cc][Ee];
VERSIONS      : [Vv][Ee][Rr][Ss][Ii][Oo][Nn][Ss];
DROP          : [Dd][Rr][Oo][Pp];
RESTRICT      : [Rr][Ee][Ss][Tt][Rr][Ii][Cc][Tt];
CASCADE       : [Cc][Aa][Ss][Cc][Aa][Dd][Ee];
VERIFY        : [Vv][Ee][Rr][Ii][Ff][Yy];
VALIDATE      : [Vv][Aa][Ll][Ii][Dd][Aa][Tt][Ee];
ONLY          : [Oo][Nn][Ll][Yy];
AT            : [Aa][Tt];
IF            : [Ii][Ff];
NOT           : [Nn][Oo][Tt];
EXISTS        : [Ee][Xx][Ii][Ss][Tt][Ss];
USING         : [Uu][Ss][Ii][Nn][Gg];
AS            : [Aa][Ss];
BY            : [Bb][Yy];
PARTITIONED   : [Pp][Aa][Rr][Tt][Ii][Tt][Ii][Oo][Nn][Ee][Dd];
TBLPROPERTIES : [Tt][Bb][Ll][Pp][Rr][Oo][Pp][Ee][Rr][Tt][Ii][Ee][Ss];
SHOW          : [Ss][Hh][Oo][Ww];
LIKE          : [Ll][Ii][Kk][Ee];
OPENIVM       : [Oo][Pp][Ee][Nn][Ii][Vv][Mm];
PROFILE       : [Pp][Rr][Oo][Ff][Ii][Ll][Ee];
QUERY         : [Qq][Uu][Ee][Rr][Yy];
EXPECT        : [Ee][Xx][Pp][Ee][Cc][Tt];
ELIGIBILITY   : [Ee][Ll][Ii][Gg][Ii][Bb][Ii][Ll][Ii][Tt][Yy];
LOG           : [Ll][Oo][Gg];
EXPLAIN       : [Ee][Xx][Pp][Ll][Aa][Ii][Nn];
CLUSTER       : [Cc][Ll][Uu][Ss][Tt][Ee][Rr];
SQL           : [Ss][Qq][Ll];
FOR           : [Ff][Oo][Rr];
WAIT          : [Ww][Aa][Ii][Tt];
PUBLICATIONS  : [Pp][Uu][Bb][Ll][Ii][Cc][Aa][Tt][Ii][Oo][Nn][Ss];
STREAMING     : [Ss][Tt][Rr][Ee][Aa][Mm][Ii][Nn][Gg];
TABLE         : [Tt][Aa][Bb][Ll][Ee];
ID            : [Ii][Dd];
TABLES        : [Tt][Aa][Bb][Ll][Ee][Ss];
LOCATION      : [Ll][Oo][Cc][Aa][Tt][Ii][Oo][Nn];
OPTIONS       : [Oo][Pp][Tt][Ii][Oo][Nn][Ss];
IN            : [Ii][Nn];
STOP          : [Ss][Tt][Oo][Pp];
DETACHED      : [Dd][Ee][Tt][Aa][Cc][Hh][Ee][Dd];
INSIGHTS      : [Ii][Nn][Ss][Ii][Gg][Hh][Tt][Ss];
BEGIN         : [Bb][Ee][Gg][Ii][Nn];
REQUEST       : [Rr][Ee][Qq][Uu][Ee][Ss][Tt];
RUN           : [Rr][Uu][Nn];
NODE          : [Nn][Oo][Dd][Ee];
AFTER         : [Aa][Ff][Tt][Ee][Rr];
LIMIT         : [Ll][Ii][Mm][Ii][Tt];
END           : [Ee][Nn][Dd];
STATUS        : [Ss][Tt][Aa][Tt][Uu][Ss];
SUCCEEDED     : [Ss][Uu][Cc][Cc][Ee][Ee][Dd][Ee][Dd];
FAILED        : [Ff][Aa][Ii][Ll][Ee][Dd];
RELEASE       : [Rr][Ee][Ll][Ee][Aa][Ss][Ee];
MATERIALIZATION : [Mm][Aa][Tt][Ee][Rr][Ii][Aa][Ll][Ii][Zz][Aa][Tt][Ii][Oo][Nn];
TARGET        : [Tt][Aa][Rr][Gg][Ee][Tt];
ERROR_CLASS   : [Ee][Rr][Rr][Oo][Rr] '_' [Cc][Ll][Aa][Ss][Ss];
ERROR_CODE    : [Ee][Rr][Rr][Oo][Rr] '_' [Cc][Oo][Dd][Ee];
ANNOTATE      : [Aa][Nn][Nn][Oo][Tt][Aa][Tt][Ee];
HASH          : [Hh][Aa][Ss][Hh];
OLD           : [Oo][Ll][Dd];
NEW           : [Nn][Ee][Ww];
POLICY        : [Pp][Oo][Ll][Ii][Cc][Yy];
DECISION      : [Dd][Ee][Cc][Ii][Ss][Ii][Oo][Nn];
REASON        : [Rr][Ee][Aa][Ss][Oo][Nn];
RESUME        : [Rr][Ee][Ss][Uu][Mm][Ee];
INPUTS        : [Ii][Nn][Pp][Uu][Tt][Ss];
FROM          : [Ff][Rr][Oo][Mm];
CURRENT       : [Cc][Uu][Rr][Rr][Ee][Nn][Tt];
SNAPSHOT      : [Ss][Nn][Aa][Pp][Ss][Hh][Oo][Tt];

EQ            : '=' | '==';
SEMICOLON     : ';';

INTEGER_VALUE : DIGIT+;
DECIMAL_VALUE : DIGIT+ '.' DIGIT* | '.' DIGIT+ | DIGIT+ ('.' DIGIT*)? [eE] [+-]? DIGIT+;
BOOLEAN_VALUE : [Tt][Rr][Uu][Ee] | [Ff][Aa][Ll][Ss][Ee];

IDENTIFIER             : (LETTER | '_') (LETTER | DIGIT | '_')*;
BACKQUOTED_IDENTIFIER  : '`' ( ~('`') | '``' )* '`';
STRING                 : '\'' ( ~('\'' | '\\') | ('\\' .) | '\'\'')* '\'';

fragment LETTER : [a-zA-Z];
fragment DIGIT  : [0-9];

SIMPLE_COMMENT : '--' ~[\r\n]* '\r'? '\n'? -> channel(HIDDEN);
BRACKETED_COMMENT : '/*' .*? '*/' -> channel(HIDDEN);
WS : [ \r\n\t]+ -> channel(HIDDEN);
UNRECOGNIZED : .;
