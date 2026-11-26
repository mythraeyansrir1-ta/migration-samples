-- Profile the free-form MAP<STRING,STRING> attributes on staged applications.
-- Used by analysts to decide which keys get promoted to real columns.
-- Variables: ${hivevar:run_date}

SELECT attr.attr_key,
       COUNT(*)                          AS occurrences,
       COUNT(DISTINCT a.application_id)  AS applications,
       COUNT(DISTINCT attr.attr_value)   AS distinct_values,
       MAX(LENGTH(attr.attr_value))      AS max_value_length
FROM synth_stage.applications_stg a
LATERAL VIEW EXPLODE(a.attributes) attr AS attr_key, attr_value
WHERE a.load_date = '${hivevar:run_date}'
GROUP BY attr.attr_key
ORDER BY occurrences DESC;
