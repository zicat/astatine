<#macro udf_time>
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS to_timestamp AS 'name.zicat.astatine.functions.ToTimestamp3' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS to_long_timestamp AS 'name.zicat.astatine.functions.ToLongTimestamp' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS to_date AS 'name.zicat.astatine.functions.Timestamp2Date' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS to_hour AS 'name.zicat.astatine.functions.Timestamp2Hour' LANGUAGE JAVA;
</#macro>

<#macro udf_statistics
    percentile\.compression = '100'
    percentile\.compression\.temporary = '100'
    hyperloglog\.number\.slot = '4096'
    hyperloglog\.number\.per\.slot = '8' >
SET 'jobparam.percentile.compression' = '${percentile\.compression}';
SET 'jobparam.percentile.compression.temporary' = '${percentile\.compression\.temporary}';
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS percentile_temporary AS 'name.zicat.astatine.functions.statistics.percentile.PercentileTemporary' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS percentile AS 'name.zicat.astatine.functions.statistics.percentile.Percentile' LANGUAGE JAVA;

SET 'jobparam.hyperloglog.number.slot' = '${hyperloglog\.number\.slot}';
SET 'jobparam.hyperloglog.number.per.slot' = '${hyperloglog\.number\.per\.slot}';
CREATE TEMPORARY FUNCTION IF NOT EXISTS hyper_log_log_temporary AS 'name.zicat.astatine.functions.statistics.hyperloglog.HyperloglogTemporary' LANGUAGE JAVA;
CREATE TEMPORARY FUNCTION IF NOT EXISTS hyper_log_log AS 'name.zicat.astatine.functions.statistics.hyperloglog.Hyperloglog' LANGUAGE JAVA;
</#macro>

<#macro udf_math
    hashcode\.seed = '12331233'>
SET 'jobparam.hashcode.seed' = '${hashcode\.seed}';
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS hash_code AS 'name.zicat.astatine.functions.math.HashCode' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS modular AS 'name.zicat.astatine.functions.math.Modular' LANGUAGE JAVA;
</#macro>

<#macro udf_basic>
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS line_separator AS 'name.zicat.astatine.functions.LineSeparator' LANGUAGE JAVA;
CREATE TEMPORARY FUNCTION IF NOT EXISTS from_json AS 'name.zicat.astatine.functions.FromJson' LANGUAGE JAVA;
CREATE TEMPORARY FUNCTION IF NOT EXISTS from_json_table AS 'name.zicat.astatine.functions.FromJsonTable' LANGUAGE JAVA;
</#macro>

<#macro udf_session_value>
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_bool_collect AS 'name.zicat.astatine.functions.SessionBoolValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_byte_collect AS 'name.zicat.astatine.functions.SessionByteValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_int_collect AS 'name.zicat.astatine.functions.SessionIntValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_long_collect AS 'name.zicat.astatine.functions.SessionLongValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_short_collect AS 'name.zicat.astatine.functions.SessionShortValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_string_collect AS 'name.zicat.astatine.functions.SessionStringValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_float_collect AS 'name.zicat.astatine.functions.SessionFloatValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_double_collect AS 'name.zicat.astatine.functions.SessionDoubleValueCollect' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS session_binary_collect AS 'name.zicat.astatine.functions.SessionBinaryValueCollect' LANGUAGE JAVA;
</#macro>
