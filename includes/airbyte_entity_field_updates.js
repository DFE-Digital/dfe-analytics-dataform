/* Generates {entity}_field_updates_{source}{suffix} tables from the Airbyte version tables.
   One row for each time a field was updated on an entity, giving the field name, its previous
   value and its new value. Derived from the {entity}_version_{source}{suffix} table by comparing
   each version to the version immediately before it (LAG ordered by valid_from).

   Differences vs the legacy {eventSourceName}_entity_field_updates model:
   - One output relation per entity (like the flattened field updates tables), keyed on the
     entity's primary key column rather than a generic entity_id/entity_table_name pair.
   - Only fields configured in dataSchema keys are compared. updated_at is never in that list, and
     historic keys are excluded (they no longer exist as columns in the Airbyte source), so the
     legacy behaviour of ignoring updated_at churn is preserved automatically.
   - An entity's first version produces no rows (LAG yields NULL previous_data, and the inner
     JOIN on UNNEST drops it), matching the legacy behaviour where creations only appear once a
     prior version exists to diff against.
   - key_updated reports the *output* (aliased) field name, matching the column names in the
     version and flattened tables, not the raw source column name.
   - With the legacy merge on, the comparison between an entity's last legacy version and its
     first Airbyte version (the seam) is not made against the Airbyte row. Legacy and Airbyte store
     some values differently (e.g. NULL vs '', or codes vs labels), so comparing across them shows
     changes that never happened. Instead, the last legacy version is compared with legacy's own
     copy of that same database write (the "echo": a legacy version a few ms after the first
     Airbyte version, which the version model drops as a duplicate but is still in the legacy
     version table). Both sides are then in legacy format, so only real changes show up, dated at
     the first Airbyte version. Where legacy has no echo (legacy never saw that write, or the first
     Airbyte version is just the snapshot taken at the cutoff), the seam comparison is skipped.
     Every other comparison is unchanged: legacy vs legacy before the seam, Airbyte vs Airbyte after.
     Because both sides of the seam come from legacy, new_value on a seam row is the legacy value, so
     fields stored differently in Airbyte (e.g. codes vs labels) show the legacy form on that row.
   - Keys added after the legacy freeze read as NULL on the legacy side of the seam.
   - Web request details (request_path etc.) come from audited_web_requests, which only starts at the
     legacy merge cutoff. Updates from legacy versions take them from the legacy version table instead.
*/

const data_functions = require("./data_functions");
const parameterFunctions = require("./parameter_functions");
const airbyteReconciliation = require("./airbyte_reconciliation");
const airbyteAudits = require("./airbyte_audits");


/* Web request columns carried on audit-linked field updates tables. The legacy version table and
   audited_web_requests both have all of these, under the same names. */
const webRequestColumns = [
    'request_user_id',
    'request_method',
    'request_path',
    'request_user_agent',
    'request_referer',
    'request_query',
    'response_content_type',
    'response_status',
    'anonymised_user_agent_and_ip',
    'device_category',
    'browser_name',
    'browser_version',
    'operating_system_name',
    'operating_system_vendor',
    'operating_system_version'
];

module.exports = (params) => {
    if (!params.enableAirbyteSource) return null;

    const suffix = params.airbyteConfig.tableSuffix || '_airbyte';

    return params.dataSchema
        // Deduped entities have no version table to build latest from
        .filter(tableSchema => !parameterFunctions.isDedupedSyncMode(params, tableSchema))
        .map(tableSchema => {
        const tableName = `${tableSchema.entityTableName}_field_updates_${params.eventSourceName}${suffix}`;
        const versionTableName = `${tableSchema.entityTableName}_version_${params.eventSourceName}${suffix}`;
        const primaryKey = tableSchema.primaryKey || params.airbyteConfig.defaultPrimaryKeyField || 'id';
        const hasTimestamps = tableSchema.hasTimestamps;
        const auditLinked = airbyteAudits.isAuditLinkEnabled(params, tableSchema);
        const materialisation = tableSchema.materialisation || 'table';

        /* The version table publishes each key under its alias when one is configured, falling
           back to the raw source column name. Must match the version model's outName exactly. */
        const outName = k => k.alias || k.keyName;

        /* Fields to diff between versions: configured keys, excluding
           - historic keys (no longer present as columns in the Airbyte source / version table)
           - the primary key itself (it can never change between versions of the same entity,
             and for tables like sign_offs/disabilities it is only in keys to give it an alias).
             Compared on the output name, mirroring the version model's mergeKeys filter. */
        const trackedKeys = (tableSchema.keys || []).filter(k => !k.historic && outName(k) !== primaryKey);

        /* Nothing to diff for this entity - don't publish a field updates relation at all. */
        if (trackedKeys.length === 0) return null;

        /* Optional (airbyteConfig.fieldUpdatesIncludeEntityColumns): optionally carries the entity's column values. 
            Off by default as it makes the table much wider. takes into account that created_at is already always on 
            the version table; updated_at only when the entity has timestamps. 
            The filter line (.filter((c, i, all)...) ensures version table columns with the same name as a field
            updates column are skipped (field_updates works out itself: key_updated, new_value, update_id, etc).. */
        const includeEntityColumns = params.airbyteConfig.fieldUpdatesIncludeEntityColumns === true;
        const versionHasTimestamps = tableSchema.hasTimestamps === undefined ?
            params.hasTimestamps === true :
            tableSchema.hasTimestamps === true;
        /* legacy versions have a NULL _airbyte_raw_id, so we can spot where legacy meets airbyte.
           at that point the comparison uses legacy's echo of the write instead (see header) */
        const legacySeam = parameterFunctions.airbyteLegacyMergeEnabledFor(params, tableSchema);
        const legacyModel = `${tableSchema.entityTableName}_version_${params.eventSourceName}`;
        /* how long after the first airbyte version legacy's echo of the same write can be. it's
           normally a few ms (legacy valid_from is the event's occurred_at). checked on Publish
           course_enrichment: nearly all echoes land within 5s, and where there's more than one legacy
           row in the window the later ones are import_entity re-sends with identical data, so taking
           the earliest is right */
        const echoWindowSeconds = 5;
        const fieldUpdateColumns = [primaryKey, 'occurred_at', 'update_id', 'key_updated', 'new_value', 'previous_value',
            'previous_occurred_at', 'seconds_since_previous_update', 'seconds_since_created', 'version_number', 'new_data', 'previous_data',
            'is_legacy_version', 'previous_is_legacy_version'
        ];
        const entityColumns = includeEntityColumns ? [
            ...trackedKeys.map(outName),
            'created_at',
            ...(versionHasTimestamps ? ['updated_at'] : [])
        ].filter((c, i, all) => !fieldUpdateColumns.includes(c) && all.indexOf(c) === i) : [];
        /* created_at is already in the CTEs if hasTimestamps is set on the entity */
        const entityCteColumnsSql = entityColumns
            .filter(c => !(hasTimestamps && c === 'created_at'))
            .map(c => `\`${c}\`,`).join('\n    ');
        const entityOutputColumnsSql = entityColumns
            .map(c => `,\n  versions_with_field_arrays.\`${c}\``).join('');

        /* same array definition and element types as the version model */
        const isArrayKey = k => k.isArray === true || k.dataType === 'integer_array';
        const arrayElementTypes = { boolean: 'BOOL', integer: 'INT64', float: 'FLOAT64', timestamp: 'TIMESTAMP', date: 'DATE', string: 'STRING' };
        const arrayElementType = k => arrayElementTypes[k.elementDataType || (k.dataType === 'integer_array' ? 'integer' : 'string')] || 'STRING';

        /* Reference version table columns by their output (aliased) names - the raw keyName does
           not exist as a column in the version table when an alias is configured.
           JSON-typed columns can't be CAST to STRING directly.
           The struct's key literal also uses the output name so that key_updated matches the
           column names consumers see in the version and flattened tables. */
        const newDataStructSql = trackedKeys.map(k => {
            const col = outName(k);
            const valueSql = (k.dataType === 'json' || isArrayKey(k)) ?
                `TO_JSON_STRING(\`${col}\`)` :
                `CAST(\`${col}\` AS STRING)`;
            return `STRUCT('${col}' AS key, ${valueSql} AS value)`;
        }).join(',\n      ');

        /* same struct read from the legacy version table, for the seam comparison. the legacy table has
           the same column names (the version model unions the two), only array keys need casting to
           their element type and sorting the same way the version model does it, so they come out in
           the same format as the rest of the table */
        const legacyCol = k => (k.pastKeyNames && !isArrayKey(k)) ?
        `COALESCE(${[outName(k), ...k.pastKeyNames].map(n => '`' + n + '`').join(', ')})` :
        '`' + outName(k) + '`';
        
        const legacyDataStructSql = trackedKeys.map(k => {
            const col = outName(k);
            const valueSql = isArrayKey(k) ?
                `TO_JSON_STRING(ARRAY(SELECT x FROM UNNEST(ARRAY(SELECT SAFE_CAST(v AS ${arrayElementType(k)}) FROM UNNEST(\`${col}\`) AS v)) AS x WHERE x IS NOT NULL ORDER BY x))` :
                k.dataType === 'json' ?
                `TO_JSON_STRING(${legacyCol(k)})` :
                `CAST(${legacyCol(k)} AS STRING)`;
            return `STRUCT('${col}' AS key, ${valueSql} AS value)`;
        }).join(',\n      ');

        /* keys added after the legacy freeze don't exist in the legacy table, so legacy_source lines it
           up by name against this typed NULL template. Types must match the version model's legacyColType */
        const legacyScalarTypes = { boolean: 'BOOL', integer: 'INT64', float: 'FLOAT64', timestamp: 'TIMESTAMP', date: 'DATE', json: 'JSON', string: 'STRING' };
        const legacyColType = k => {
            if (isArrayKey(k)) return k.dataType === 'integer_array' ? 'ARRAY<INT64>' : 'ARRAY<STRING>';
            if (k.valueMappings) return 'STRING';
            return legacyScalarTypes[k.dataType] || 'STRING';
        };
        const legacyTemplateNames = new Set();
        const legacyTemplateCols = trackedKeys.filter(k => !isArrayKey(k)).flatMap(k =>
            [outName(k), ...(isArrayKey(k) ? [] : (k.pastKeyNames || []))]
                .filter(n => !legacyTemplateNames.has(n.toLowerCase()) && legacyTemplateNames.add(n.toLowerCase()))
                .map(n => `CAST(NULL AS ${legacyColType(k)}) AS \`${n}\``)
        ).join(', ');

        return publish(tableName, {
                ...params.defaultConfig,
                type: materialisation,
                /* The schema assertions are already upstream of this table via the version table
                   (ctx.ref below), so they don't need repeating here. The reconciliation apply
                   operation is not in the ref graph, so it does. */
                dependencies: [
                    ...(params.airbyteReconciliation.enabled
                        ? [airbyteReconciliation.reconciliationNames(params, tableSchema).applyOperationName]
                        : []),
                    ...(airbyteAudits.isAuditLinkEnabled(params, tableSchema)
                        ? [airbyteAudits.auditNames(params, tableSchema).applyOperationName]
                        : [])
                ],
                ...(materialisation == 'table' ? {
                    assertions: {
                        uniqueKey: [
                            [primaryKey, "occurred_at", "key_updated"]
                        ],
                        nonNull: [primaryKey, "occurred_at", "key_updated"]
                    }
                } : {}),
                bigquery: {
                    ...(materialisation == 'table' ? {
                        partitionBy: "DATE(occurred_at)",
                        clusterBy: [primaryKey, "key_updated"]
                    } : {}),
                    labels: {
                        eventsource: params.eventSourceName.toLowerCase(),
                        sourcedataset: params.bqDatasetName.toLowerCase(),
                        sourcetype: 'airbyte',
                        entitytabletype: 'field_updates'
                    }
                },
                tags: [params.eventSourceName.toLowerCase(), 'airbyte', 'field_updates'],
                description: `[AIRBYTE] One row for each time a field was updated on a ${tableSchema.entityTableName} entity, giving the field name, its previous value and its new value. Derived from ${versionTableName} by comparing each version to the one immediately before it. An entity's first version, and changes to created_at/updated_at/${primaryKey}, are not included.${legacySeam ? ` At the point an entity moves from legacy to Airbyte versions, the last legacy version is compared with legacy's own copy of that first Airbyte write (so both sides are in the same format), and the comparison is skipped where legacy has no copy.` : ``} ${tableSchema.description || ''}`,
                columns: {
                    [primaryKey]: {
                        description: `Primary key of the ${tableSchema.entityTableName} entity that was updated.`,
                        bigqueryPolicyTags: tableSchema.hidePrimaryKey && params.hiddenPolicyTagLocation ? [params.hiddenPolicyTagLocation] : []
                    },
                    occurred_at: "Timestamp of the entity version that this field update was part of (valid_from in the version table).",
                    update_id: `UID for the collection of field updates that took place to this entity at this time. One-way hash of ${primaryKey} and occurred_at. Useful for COUNT DISTINCTs.`,
                    key_updated: "The name of the field that was updated, as it appears in the version table (i.e. the configured alias where one exists).",
                    new_value: {
                        description: "The value of this field after it was updated, cast to a string. Hidden because it may contain values of some fields which are configured to be hidden.",
                        bigqueryPolicyTags: params.hiddenPolicyTagLocation ? [params.hiddenPolicyTagLocation] : []
                    },
                    previous_value: {
                        description: "The value of this field before it was updated, cast to a string. Hidden because it may contain values of some fields which are configured to be hidden.",
                        bigqueryPolicyTags: params.hiddenPolicyTagLocation ? [params.hiddenPolicyTagLocation] : []
                    },
                    previous_occurred_at: "Timestamp this entity was previously updated (valid_from of the previous version).",
                    ...(includeEntityColumns ? {
                        ...Object.assign({}, ...parameterFunctions.getKeyColumns(trackedKeys.filter(k => entityColumns.includes(outName(k))))),
                        created_at: "Timestamp this entity was first saved in the source database, as of the version this update belongs to.",
                        ...(versionHasTimestamps ? {
                            updated_at: "Timestamp this entity was last updated in the source database, as of the version this update belongs to."
                        } : {})
                    } : {}),
                    seconds_since_previous_update: "The number of seconds between occurred_at and previous_occurred_at.",
                    ...(auditLinked ? {
                        request_uuid: "UUID of the web request that caused this update, linked via the audits table. NULL if no matching audit was found (e.g. the change was made by a background job rather than a web request).",
                        request_user_id: "If a user was logged in when they sent a web request event that caused this update, then this is the UID of this user.",
                        request_method: "Whether the web request that caused this update was a GET or a POST request.",
                        request_path: "The path, starting with a / and excluding any query parameters, of the web request that caused this update.",
                        request_user_agent: "The user agent of the web request that caused this update. Allows a user's browser and operating system to be identified.",
                        request_referer: "The URL of any page the user was viewing when they initiated the web request that caused this update. This is the full URL, including protocol (https://) and any query parameters, if the browser shared these with our application as part of the web request. It is very common for this referer to be truncated for referrals from external sites.",
                        request_query: "ARRAY of STRUCTs, each with a key and a value. Contains any query parameters that were sent to the application as part of the web request that caused this update.",
                        response_content_type: "Content type of any data that was returned to the browser following the web request that caused this update. For example, 'text/html; charset=utf-8'. Image views, for example, may have a non-text/html content type.",
                        response_status: "HTTP response code returned by the application in response to the web request that caused this update. See https://developer.mozilla.org/en-US/docs/Web/HTTP/Status.",
                        anonymised_user_agent_and_ip: "One way hash of a combination of the IP address and user agent of the user who made the web request that caused this update. Can be used to identify the user anonymously, even when user_id is not set. Cannot be used to identify the user over a time period of longer than about a month, because of IP address changes and browser updates.",
                        device_category: "The category of device used to cause this update - desktop, mobile, bot or unknown.",
                        browser_name: "The name of the browser that caused this update.",
                        browser_version: "The version of the browser that caused this update.",
                        operating_system_name: "The name of the operating system that caused this update.",
                        operating_system_vendor: "The vendor of the operating system that caused this update.",
                        operating_system_version: "The version of the operating system that caused this update."
                    } : {}),
                    ...(hasTimestamps ? {
                        seconds_since_created: "The number of seconds between occurred_at and created_at."
                    } : {})
                }
            })
            .query(ctx => `
WITH versions_with_new_data AS (
  SELECT
    ${primaryKey},
    ${auditLinked ? `request_uuid,` : ``}
    version_number,
    valid_from AS occurred_at,
    ${hasTimestamps ? `created_at,` : ``}
    ${entityCteColumnsSql}
    ${legacySeam ? `_airbyte_raw_id IS NULL AS is_legacy_version,` : ``}
    [${newDataStructSql}] AS new_data
  FROM
    ${ctx.ref(versionTableName)}
),
${legacySeam ? `versions_with_field_arrays_before_seam_swap` : `versions_with_field_arrays`} AS (
  SELECT
    ${primaryKey},
    ${auditLinked ? `request_uuid,` : ``}
    occurred_at,
    ${hasTimestamps ? `created_at,` : ``}
    ${entityCteColumnsSql}
    new_data,
    ${legacySeam ? `is_legacy_version,
    LAG(is_legacy_version) OVER versions_of_this_entity AS previous_is_legacy_version,` : ``}
    LAG(new_data) OVER versions_of_this_entity AS previous_data,
    LAG(occurred_at) OVER versions_of_this_entity AS previous_occurred_at
  FROM
    versions_with_new_data
  WINDOW versions_of_this_entity AS (
    PARTITION BY ${primaryKey}
    /* Order by valid_from (aliased occurred_at), not version_number: incremental runs of the
       version table number only that run's batch, so version_number repeats within an entity. */
    ORDER BY occurred_at ASC
  )
),
${legacySeam ? `
legacy_source AS (
  SELECT ${legacyTemplateCols} FROM (SELECT 1) WHERE FALSE
  FULL OUTER UNION ALL BY NAME
  SELECT * FROM ${ctx.ref(legacyModel)}
),

legacy_versions AS (
  /* the original (unmerged) legacy version table, which still has the echoes */
  SELECT
    CAST(${primaryKey} AS STRING) AS ${primaryKey},
    valid_from,
    [${legacyDataStructSql}] AS legacy_data
  FROM
    legacy_source
),
seam_swaps AS (
  /* at the seam, take both sides from the legacy table: the last legacy version, and legacy's echo
     of the first airbyte write (the earliest legacy version within the window after it) */
  SELECT
    v.${primaryKey},
    v.occurred_at,
    previous_legacy.legacy_data AS seam_previous_data,
    echo.legacy_data AS seam_new_data
  FROM
    versions_with_field_arrays_before_seam_swap AS v
    JOIN legacy_versions AS previous_legacy
      ON previous_legacy.${primaryKey} = CAST(v.${primaryKey} AS STRING)
      AND previous_legacy.valid_from = v.previous_occurred_at
    JOIN legacy_versions AS echo
      ON echo.${primaryKey} = CAST(v.${primaryKey} AS STRING)
      AND echo.valid_from BETWEEN v.occurred_at AND TIMESTAMP_ADD(v.occurred_at, INTERVAL ${echoWindowSeconds} SECOND)
  WHERE
    IFNULL(v.previous_is_legacy_version, FALSE) AND NOT v.is_legacy_version
  QUALIFY ROW_NUMBER() OVER (PARTITION BY v.${primaryKey}, v.occurred_at ORDER BY echo.valid_from ASC) = 1
),
versions_with_field_arrays AS (
  /* every comparison as normal, except the seam: swap in the legacy pair where there's an echo,
     and drop the seam comparison where there isn't one */
  SELECT
    v.* REPLACE (
      IF(s.${primaryKey} IS NOT NULL, s.seam_new_data, v.new_data) AS new_data,
      IF(s.${primaryKey} IS NOT NULL, s.seam_previous_data, v.previous_data) AS previous_data
    )
  FROM
    versions_with_field_arrays_before_seam_swap AS v
    LEFT JOIN seam_swaps AS s
      ON s.${primaryKey} = v.${primaryKey}
      AND s.occurred_at = v.occurred_at
  WHERE
    NOT (IFNULL(v.previous_is_legacy_version, FALSE) AND NOT v.is_legacy_version)
    OR s.${primaryKey} IS NOT NULL
),` : ``}
field_updates AS (
  SELECT
  versions_with_field_arrays.${primaryKey},
  occurred_at,
  FARM_FINGERPRINT(${primaryKey} || CAST(occurred_at AS STRING)) AS update_id,
  ${auditLinked ? `request_uuid,` : ``}
  new_data_combined.key AS key_updated,
  new_data_combined.value AS new_value,
  previous_data_combined.value AS previous_value,
  previous_occurred_at,
  TIMESTAMP_DIFF(occurred_at, previous_occurred_at, SECOND) AS seconds_since_previous_update
  ${hasTimestamps ? `, TIMESTAMP_DIFF(occurred_at, created_at, SECOND) AS seconds_since_created` : ``}${entityOutputColumnsSql}
FROM
  versions_with_field_arrays
  CROSS JOIN UNNEST(new_data) AS new_data_combined
  JOIN UNNEST(previous_data) AS previous_data_combined ON new_data_combined.key = previous_data_combined.key
WHERE
  IFNULL(new_data_combined.value, "null") != IFNULL(previous_data_combined.value, "null")
)${auditLinked && legacySeam ? `,
legacy_web_requests AS (
  /* web request details for legacy versions. The version model keeps legacy valid_from unchanged, so
     (primary key, valid_from) identifies the version. One row per version so the join can't fan out. */
  SELECT
    CAST(${primaryKey} AS STRING) AS ${primaryKey},
    valid_from,
    ${webRequestColumns.join(',\n    ')}
  FROM
    ${ctx.ref(legacyModel)}
  WHERE
    request_uuid IS NOT NULL
    ${params.webRequestEventExpirationDays ? `AND DATE(valid_from) >= CURRENT_DATE - ${params.webRequestEventExpirationDays}` : ``}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(${primaryKey} AS STRING), valid_from ORDER BY request_uuid) = 1
)` : ``}
${auditLinked ? `
SELECT
  field_updates.*,
  ${webRequestColumns.map(c => legacySeam ? `COALESCE(web.${c}, legacy_web.${c}) AS ${c}` : `web.${c}`).join(',\n  ')}
FROM field_updates
LEFT JOIN ${ctx.ref(airbyteAudits.auditNames(params, tableSchema).auditedWebRequestsTableName)} AS web
  ON web.request_uuid = field_updates.request_uuid
${legacySeam ? `LEFT JOIN legacy_web_requests AS legacy_web
  ON legacy_web.${primaryKey} = CAST(field_updates.${primaryKey} AS STRING)
  AND legacy_web.valid_from = field_updates.occurred_at` : ``}` 
  : `SELECT * FROM field_updates`}
`)
            .postOps(ctx => materialisation == 'table'
                /* Key constraints can only be set on tables - ALTER TABLE ... ADD PRIMARY KEY /
                   ADD CONSTRAINT fails with "ALTER TABLE only supports altering constraints for
                   tables" when the entity is materialised as a view. */
                ?
                `${data_functions.setKeyConstraints(ctx, dataform, {
                    primaryKey: `${primaryKey}, occurred_at, key_updated`,
                    foreignKeys: [
                        {keyInThisTable: `${primaryKey}, occurred_at`, foreignTable: versionTableName, keyInForeignTable: `${primaryKey}, valid_from`}
                    ]
                })}` :
                ``)
    }).filter(Boolean);
};