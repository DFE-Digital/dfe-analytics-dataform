const validTopLevelParameters = ['eventSourceName',
    'bqEventsTableName',
    'urlRegex',
    'dataSchema',
    'customEventSchema',
    'bqProjectName',
    'bqDatasetName',
    'bqEventsTableNameSpace',
    'transformEntityEvents',
    'enableSessionTables',
    'enableSessionDetailsTable',
    'enableMonitoring',
    'eventsDataFreshnessDays',
    'eventsDataFreshnessDisableDuringRange',
    'assertionDisableDuringDateRanges',
    'compareChecksums',
    'funnelDepth',
    'requestPathGroupingRegex',
    'dependencies',
    'attributionParameters',
    'attributionDomainExclusionRegex',
    'socialRefererDomainRegex',
    'searchEngineRefererDomainRegex',
    'disabled',
    'hiddenPolicyTagLocation',
    'expirationDays',
    'webRequestEventExpirationDays',
    'includeEventTags',
    // Airbyte parameters
    'enableAirbyteSource',
    'airbyteConfig',
    'airbyteHeartbeat',
    'hasTimestamps',
    'airbyteSyncMode',
    'airbyteReconciliation',
    'enabledAirbyteLegacyMerge',
    'airbyteLegacyMergeCutoff',
    'airbyteAudit',
    'versionOrderBy'
];
const validDataSchemaTableParameters = ['entityTableName',
    'description',
    'keys',
    'primaryKey',
    'hidePrimaryKey',
    'dataFreshnessDays',
    'dataFreshnessDisableDuringRange',
    'materialisation',
    'expirationDays',
    'hasTimestamps',
    'versionOrderBy',
    'includeLegacyHistory',
    'auditableType',
    'airbyteSyncMode'
];
const validCustomEventSchemaEventParameters = ['eventType',
    'description',
    'keys',
    'dataFreshnessDays',
    'dataFreshnessDisableDuringRange',
    'expirationDays'
];
const validDataSchemaKeyParameters = ['keyName',
    'dataType',
    'isArray',
    'arraySource',
    'description',
    'alias',
    'pastKeyNames',
    'historic',
    'foreignKeyName',
    'foreignKeyTable',
    'hidden',
    'hiddenPolicyTagLocation',
    'valueMappings',
    'elementDataType',
    'preserveArrayOrder'
];
const validCustomEventSchemaKeyParameters = ['keyName',
    'dataType',
    'isArray',
    'description',
    'alias',
    'pastKeyNames',
    'historic',
    'foreignKeyName',
    'foreignKeyTable',
    'hidden',
    'hiddenPolicyTagLocation'
];

const invalidCustomEventTypes = ['create_entity',
    'update_entity',
    'delete_entity',
    'import_entity',
    'initialise_analytics',
    'entity_table_check',
    'import_entity_table_check',
    'web_request'
];

const validSyncModes = ['incremental_append', 'incremental_append_deduped'];

function validateParams(params) {
    Object.keys(params).forEach(key => {
        if (!validTopLevelParameters.includes(key)) {
            throw new Error(`Invalid top level parameter passed to dfeAnalyticsDataform(): ${key}. Valid top level parameters are: ${validTopLevelParameters.sort().join(', ')}`);
        }
    });

    if (!/^[A-Za-z0-9_]*$/.test(params.eventSourceName)) {
        throw new Error(`eventSourceName ${params.eventSourceName} contains characters that are not alphanumeric or an underscore`);
    } else if ((!(Number.isInteger(params.expirationDays) || params.expirationDays == false)) || params.expirationDays < 0) {
        throw new Error(`No valid top level expirationDays parameter specified. expirationDays must be a positive integer or false.`)
        // this will allow webRequestEventExpirationDays = 0, is this intentional?
    } else if (params.webRequestEventExpirationDays && !(Number.isInteger(params.webRequestEventExpirationDays) && params.webRequestEventExpirationDays > 0)) {
        throw new Error(`webRequestEventExpirationDays is not a positive integer.`)
    } else if (params.webRequestEventExpirationDays > params.expirationDays) {
        throw new Error(`${params.webRequestEventExpirationDays} day data retention schedule set in webRequestEventExpirationDays would result in a longer data retention schedule than the top level expirationDays parameter, so would do nothing. Set it to a shorter time period, or do not set it all.`)
    }

    // Loop through dataSchema to handle errors
    params.dataSchema.forEach(tableSchema => {
        Object.keys(tableSchema).forEach(param => {
            if (!validDataSchemaTableParameters.includes(param)) {
                throw new Error(`Invalid table level parameter in dataSchema passed to dfeAnalyticsDataform() for the ${tableSchema.entityTableName} table: ${param}. Valid table level parameters are: ${validDataSchemaTableParameters.sort().join(', ')}`);
            }
        });
        if (tableSchema.materialisation && tableSchema.materialisation != 'view' && tableSchema.materialisation != 'table') {
            throw new Error(`Value of materialisationType ${tableSchema.materialisation} for table ${tableSchema.entityTableName} in dataSchema must be either 'view' or 'table'.`);
        }
        if (tableSchema.primaryKey == "id") {
            throw new Error(`primaryKey for the ${tableSchema.entityTableName} table is set to 'id', which is the default value for primaryKey. If id is the primary key for this table in the database, remove the primaryKey configuration for this table in your dataSchema. If id is not the primary key for this table in the database, set primaryKey to the correct primary key.`);
        }
        if (tableSchema.hidePrimaryKey && !params.hiddenPolicyTagLocation) {
            throw new Error(`hiddenPolicyTagLocation not set at eventDataSource level even though hidePrimaryKey is ${tableSchema.hidePrimaryKey} for the ${tableSchema.entityTableName} table.`);
        }
        if (tableSchema.expirationDays && (tableSchema.expirationDays < 0 || !Number.isInteger(tableSchema.expirationDays))) {
            throw new Error(`expirationDays for the ${tableSchema.entityTableName} table is not a positive integer.`)
        }
        if (tableSchema.expirationDays > params.expirationDays) {
            throw new Error(`${tableSchema.expirationDays} day data retention schedule set in expirationDays for the ${tableSchema.entityTableName} table would result in a longer data retention schedule than the top level expirationDays parameter (${params.expirationDays} days), so would do nothing. Set it to a shorter time period, or do not set it all.`)
        }
        // Read as `!== false` when deciding whether to merge legacy history, so a quoted "false" would silently keep the merge on
        if (tableSchema.includeLegacyHistory !== undefined && typeof tableSchema.includeLegacyHistory !== 'boolean') {
            throw new Error(`includeLegacyHistory for the ${tableSchema.entityTableName} table must be a boolean value (true or false), not "${tableSchema.includeLegacyHistory}".`);
        }
        if (entity.airbyteSyncMode !== undefined && !validSyncModes.includes(entity.airbyteSyncMode)) {
            throw new Error(`airbyteSyncMode for entity '${entity.entityTableName}' must be one of ...`);
        }
        if (isDedupedSyncMode(params, entity) && entity.auditableType) {
            throw new Error(`Entity '${entity.entityTableName}' has airbyteSyncMode 'incremental_append_deduped', so it has no version table and auditableType cannot be set.`);
        }
        tableSchema.keys.forEach(key => {
            Object.keys(key).forEach(param => {
                if (!validDataSchemaKeyParameters.includes(param)) {
                    throw new Error(`Invalid field level parameter in dataSchema passed to dfeAnalyticsDataform() for the ${key.keyName} field in the ${tableSchema.entityTableName} table: ${param}. Valid field level parameters are: ${validDataSchemaKeyParameters.sort().join(', ')}`);
                }
            });
            if (key.dataType && !['boolean', 'timestamp', 'date', 'integer', 'integer_array', 'float', 'json', 'string'].includes(key.dataType)) {
                throw new Error(`Unrecognised dataType '${key.dataType}' for field '${key.keyName}'. dataType should be set to boolean, timestamp, date, integer, integer_array, float, json or string or not set.`);
            } else if (['id', 'created_at', 'updated_at'].includes(key.alias || key.keyName)) {
                throw new Error(`${key.keyName}' is included as a field in the ${tableSchema.entityTableName}_version_${params.eventSourceName} table generated by dfe-analytics-dataform automatically, so would produce a table with more than one column with the same name. Remove this field from your dataSchema to prevent this error. Or if you're sure that you want to include the same field more than once, use an alias by setting 'alias: "alternative_name_for_${key.keyName}"' for this field in your dataSchema.`);
            } else if (['valid_from', 'valid_to', 'event_type', 'request_uuid', 'request_path', 'request_user_id', 'request_method', 'request_user_agent', 'request_referer', 'request_query', 'response_content_type', 'response_status', 'anonymised_user_agent_and_ip', 'device_category', 'browser_name', 'browser_version', 'operating_system_name', 'operating_system_vendor', 'operating_system_version'].includes(key.alias || key.keyName)) {
                throw new Error(`'${key.keyName}' is the same as a field name in the ${tableSchema.entityTableName}_version_${params.eventSourceName} table generated by dfe-analytics-dataform, so would produce a table with two columns with the same name. Set 'alias: "alternative_name_for_${key.keyName}"' for this field in your dataSchema to prevent this error.`);
            } else if (['entity_id', 'new_value', 'previous_value', 'key_updated', 'update_id', 'previous_occurred_at', 'seconds_since_previous_update', 'seconds_since_created', 'previous_event_type'].includes(key.alias || key.keyName)) {
                throw new Error(`'${key.keyName}' is the same as a field name in the ${tableSchema.entityTableName}_field_updates_${params.eventSourceName} table generated by dfe-analytics-dataform, so would produce a table with two columns with the same name. Set 'alias: "alternative_name_for_${key.keyName}"' for this field in your dataSchema to prevent this error.`);
            }
            if (key.hidden && !(key.hidden === true || key.hidden === false)) {
                throw new Error(`hidden for the ${key.keyName} field in the ${tableSchema.entityTableName} table is not a boolean value. Ensure it is set to true or false, and that it is not in quotes.`);
            }
            if (key.hidden && !(key.hiddenPolicyTagLocation || params.hiddenPolicyTagLocation)) {
                throw new Error(`hiddenPolicyTagLocation not set at either eventDataSource level or key level for the ${key.keyName} field in the ${tableSchema.entityTableName} table, even though hidden is ${key.hidden}`);
            }
            if ((key.keyName == tableSchema.primaryKey) && (key.hidden === true || key.hidden === false)) {
                throw new Error(`The ${key.keyName} field in the ${tableSchema.entityTableName} table has 'hidden' parameter set at field level even though it is the primary key. Set the 'hidePrimaryKey' parameter at table level for this table instead.`);
            }
            if (key.valueMappings !== undefined) {
                if (typeof key.valueMappings !== 'object' || Array.isArray(key.valueMappings) || key.valueMappings === null) {
                    throw new Error(`valueMappings for the ${key.keyName} field in the ${tableSchema.entityTableName} table must be a plain object (e.g. { "0": "draft", "1": "submitted" }).`);
                }
                if (Object.keys(key.valueMappings).length === 0) {
                    throw new Error(`valueMappings for the ${key.keyName} field in the ${tableSchema.entityTableName} table is empty. Either add mappings or remove the valueMappings attribute.`);
                }
                const resolvedDataType = key.dataType || 'string';
                if (resolvedDataType !== 'string') {
                    throw new Error(`valueMappings for the ${key.keyName} field in the ${tableSchema.entityTableName} table requires dataType to be 'string' (or omitted), but got '${resolvedDataType}'. The output of a valueMappings translation is always a string.`);
                }
                Object.entries(key.valueMappings).forEach(([k, v]) => {
                    if (typeof v !== 'string') {
                        throw new Error(`valueMappings for the ${key.keyName} field in the ${tableSchema.entityTableName} table: all values must be strings, but the mapping for key "${k}" is ${typeof v}.`);
                    }
                });
            }

            // preserveArrayOrder is read as `=== true`, so a quoted value would silently do nothing
            if (key.preserveArrayOrder !== undefined && typeof key.preserveArrayOrder !== 'boolean') {
                throw new Error(`preserveArrayOrder for the ${key.keyName} field in the ${tableSchema.entityTableName} table is not a boolean value. Ensure it is set to true or false, and that it is not in quotes.`);
            }
            // 'json' is excluded: JSON is not orderable or groupable in BigQuery, so an array of it
            // cannot be stored in a canonical order
            if (key.elementDataType && !['boolean', 'timestamp', 'date', 'integer', 'float', 'string'].includes(key.elementDataType)) {
                throw new Error(`Unrecognised elementDataType '${key.elementDataType}' for the ${key.keyName} field in the ${tableSchema.entityTableName} table. elementDataType should be set to boolean, timestamp, date, integer, float or string, or not set.`);
            }
        })
    });
    // Loop through customEventSchema to handle errors
    params.customEventSchema.forEach(customEvent => {
        if (invalidCustomEventTypes.includes(customEvent.eventType)) {
            throw new Error(`Custom event type ${customEvent.eventType} is an event type streamed by dfe-analytics by default, so it is not a custom event`);
        };
        if (customEvent.expirationDays && (customEvent.expirationDays < 0 || !Number.isInteger(customEvent.expirationDays))) {
            throw new Error(`expirationDays for the ${customEvent.eventType} custom event is not a positive integer.`)
        };
        if (customEvent.expirationDays > params.expirationDays) {
            throw new Error(`${customEvent.expirationDays} day data retention schedule set in expirationDays for the ${customEvent.eventType} custom event would result in a longer data retention schedule than the top level expirationDays parameter (${params.expirationDays} days), so would do nothing. Set it to a shorter time period, or do not set it all.`)
        };
        Object.keys(customEvent).forEach(param => {
            if (!validCustomEventSchemaEventParameters.includes(param)) {
                throw new Error(`Invalid event level parameter in customEventSchema passed to dfeAnalyticsDataform() for the ${customEvent.eventType} custom event: ${param}. Valid event level parameters are: ${validCustomEventSchemaEventParameters.sort().join(', ')}`);
            }
        });
        customEvent.keys.forEach(key => {
            Object.keys(key).forEach(param => {
                if (!validCustomEventSchemaKeyParameters.includes(param)) {
                    throw new Error(`Invalid field level parameter in customEventSchema passed to dfeAnalyticsDataform() for the ${key.keyName} field in the ${customEvent.eventType} custom event: ${param}. Valid field level parameters are: ${validCustomEventSchemaKeyParameters.sort().join(', ')}`);
                }
            });
            if (key.dataType && !['boolean', 'timestamp', 'date', 'integer', 'integer_array', 'float', 'json', 'string'].includes(key.dataType)) {
                throw new Error(`Unrecognised dataType '${key.dataType}' for field '${key.keyName}'. dataType should be set to boolean, timestamp, date, integer, integer_array, float, json or string or not set.`);
            } else if (['occurred_at', 'request_uuid', 'request_path', 'request_user_id', 'request_method', 'request_user_agent', 'request_referer', 'request_query', 'response_content_type', 'response_status', 'anonymised_user_agent_and_ip', 'device_category', 'browser_name', 'browser_version', 'operating_system_name', 'operating_system_vendor', 'operating_system_version'].includes(key.alias || key.keyName)) {
                throw new Error(`'${key.keyName}' is the same as a field name in the ${customEvent.eventType}_${params.eventSourceName} table generated by dfe-analytics-dataform, so would produce a table with two columns with the same name. Set 'alias: "alternative_name_for_${key.keyName}"' for this field in your customEventSchema to prevent this error.`);
            }
            if (key.hidden && !(key.hidden === true || key.hidden === false)) {
                throw new Error(`hidden for the ${key.keyName} field in the ${customEvent.eventType} custom event is not a boolean value. Ensure it is set to true or false, and that it is not in quotes.`);
            }
            if (key.hidden && !(key.hiddenPolicyTagLocation || params.hiddenPolicyTagLocation)) {
                throw new Error(`hiddenPolicyTagLocation not set at either eventDataSource level or key level for the ${key.keyName} field in the ${customEvent.eventType} custom event, even though hidden is ${key.hidden}`);
            }
        })
    });

    // Airbyte-specific validation
    if (params.enableAirbyteSource) {
        ['enableAirbyteSource'].forEach(param => {
            if (params[param] !== undefined && typeof params[param] !== 'boolean') {
                throw new Error(`${param} must be a boolean value (true or false), not "${params[param]}".`);
            }
        });

        if (!params.airbyteConfig) {
            throw new Error("airbyteConfig configuration block is required at the top level of the configuration passed to dfeAnalyticsDataform() when enableAirbyteSource is true.");
        }
        if (!params.airbyteConfig.datasetName) {
            throw new Error("datasetName parameter is required in the airbyteConfig configuration block when enableAirbyteSource is true");
        }

        if (params.hasTimestamps !== undefined && typeof params.hasTimestamps !== 'boolean') {
            throw new Error(`hasTimestamps must be a boolean value (true or false), not "${params.hasTimestamps}".`);
        }

        // null is the index.js default and means "use the per-entity default"
        if (params.versionOrderBy != null && !['updated_at', 'cdc'].includes(params.versionOrderBy)) {
            throw new Error(`versionOrderBy must be 'updated_at' or 'cdc', not "${params.versionOrderBy}".`);
        }

        if (params.airbyteSyncMode !== undefined && !validSyncModes.includes(params.airbyteSyncMode)) {
            throw new Error(`airbyteSyncMode must be one of ${validSyncModes.join(', ')}, not "${params.airbyteSyncMode}".`);
        }

        // Validate dataSchema has required fields for Airbyte
        params.dataSchema.forEach(entity => {
            if (!entity.entityTableName) {
                throw new Error("Each entity in dataSchema must have 'entityTableName' for Airbyte processing");
            }
            if (!entity.keys) {
                throw new Error(`Entity '${entity.entityTableName}' must have 'keys' defined for Airbyte processing`);
            }
            if (entity.hasTimestamps !== undefined && typeof entity.hasTimestamps !== 'boolean') {
                throw new Error(`hasTimestamps for entity '${entity.entityTableName}' must be a boolean value (true or false), not "${entity.hasTimestamps}".`);
            }
            // The 'updated_at' requires hasTimestamps check lives in airbyte_entity_version.js,
            // because hasTimestamps isn't resolved per entity until setDefaultSchemaParameters runs
            if (entity.versionOrderBy !== undefined && !['updated_at', 'cdc'].includes(entity.versionOrderBy)) {
                throw new Error(`versionOrderBy for entity '${entity.entityTableName}' must be 'updated_at' or 'cdc', not "${entity.versionOrderBy}".`);
            }
            if (entity.airbyteSyncMode !== undefined && !validSyncModes.includes(entity.airbyteSyncMode)) {
                throw new Error(`airbyteSyncMode for entity '${entity.entityTableName}' must be one of ${validSyncModes.join(', ')}, not "${entity.airbyteSyncMode}".`);
            }
            // Audit linkage writes onto the version table, which deduped entities don't have
            if (isDedupedSyncMode(params, entity) && entity.auditableType) {
                throw new Error(`Entity '${entity.entityTableName}' has airbyteSyncMode 'incremental_append_deduped', so it has no version table and auditableType cannot be set.`);
            }
        });
    }

    // Read as `=== true` in the events model, so a non-boolean would silently disable the feature
    if (params.includeEventTags !== undefined && typeof params.includeEventTags !== 'boolean') {
        throw new Error(`includeEventTags must be a boolean value (true or false), not "${params.includeEventTags}".`);
    }
    
    if (params.airbyteReconciliation !== undefined) {
        if (typeof params.airbyteReconciliation !== 'object' || params.airbyteReconciliation === null) {
            throw new Error(`airbyteReconciliation must be an object, not "${params.airbyteReconciliation}".`);
        }
        if (params.airbyteReconciliation.enabled !== undefined && typeof params.airbyteReconciliation.enabled !== 'boolean') {
            throw new Error(`airbyteReconciliation.enabled must be a boolean, not "${params.airbyteReconciliation.enabled}".`);
        }
    }

    if (params.airbyteAudit !== undefined) {
        if (typeof params.airbyteAudit !== 'object' || params.airbyteAudit === null) {
            throw new Error(`airbyteAudit must be an object, not "${params.airbyteAudit}".`);
        }
        if (params.airbyteAudit.enabled !== undefined && typeof params.airbyteAudit.enabled !== 'boolean') {
            throw new Error(`airbyteAudit.enabled must be a boolean, not "${params.airbyteAudit.enabled}".`);
        }
        if (params.airbyteAudit.enabled) {
            if (!params.enableAirbyteSource) {
                throw new Error(`airbyteAudit.enabled is true but enableAirbyteSource is false.`);
            }
            if (params.airbyteAudit.matchToleranceSeconds !== undefined &&
                !(Number.isInteger(params.airbyteAudit.matchToleranceSeconds) && params.airbyteAudit.matchToleranceSeconds > 0)) {
                throw new Error(`airbyteAudit.matchToleranceSeconds must be a positive integer.`);
            }
            if (params.airbyteAudit.backfill !== undefined && typeof params.airbyteAudit.backfill !== 'boolean') {
                throw new Error(`airbyteAudit.backfill must be a boolean, not "${params.airbyteAudit.backfill}".`);
            }

            const railsClassName = /^[A-Z][A-Za-z0-9]*(::[A-Z][A-Za-z0-9]*)*$/;
            params.dataSchema.forEach(entitySchema => {
                const t = entitySchema.auditableType;
                if (t === undefined || t === null) return; // entity not opted in
                if (typeof t !== 'string' || !railsClassName.test(t)) {
                throw new Error(
                    `auditableType for ${entitySchema.entityTableName} must be a Rails class name ` +
                    `(e.g. "ApplicationChoice" or "Admin::User"), not "${t}".`
                );
                }
            });

            if (!params.dataSchema.some(e => e.auditableType)) {
                throw new Error(`airbyteAudit.enabled is true but no dataSchema entity sets auditableType, so no audit linkage would be generated.`);
            }
        }
    }

    // Read as `=== true` in the Airbyte version model, so a non-boolean would silently disable the merge
    if (params.enabledAirbyteLegacyMerge !== undefined && typeof params.enabledAirbyteLegacyMerge !== 'boolean') {
        throw new Error(`enabledAirbyteLegacyMerge must be a boolean value (true or false), not "${params.enabledAirbyteLegacyMerge}".`);
    }

    return params;
}

// Whether pre-cutoff history from the legacy <entity>_version_<source> table should be merged into this entity's Airbyte version table
function airbyteLegacyMergeEnabledFor(params, tableSchema) {
    return params.enabledAirbyteLegacyMerge === true &&
        tableSchema.includeLegacyHistory !== false &&
        !isDedupedSyncMode(params, tableSchema);
}

function isDedupedSyncMode(params, tableSchema) {
    return (tableSchema.airbyteSyncMode || params.airbyteSyncMode) === 'incremental_append_deduped';
}

function setDefaultSchemaParameters(params) {
    // Loop through dataSchema to set default values
    params.dataSchema.forEach(tableSchema => {
        // Set default value of materialisation to 'table' for all tables in dataSchema if not set explicitly
        if (!tableSchema.materialisation) {
            tableSchema.materialisation = 'table';
        }

        if (tableSchema.hasTimestamps === undefined) {
            tableSchema.hasTimestamps = params.hasTimestamps !== undefined
                ? params.hasTimestamps
                : true;
        }
        
        // Set default value of key level hiddenPolicyTagLocation to match event source level hiddenPolicyTagLocation if not set explicitly and the field is actually hidden
        tableSchema.keys.forEach(key => {
            if (key.hidden && !key.hiddenPolicyTagLocation) {
                key.hiddenPolicyTagLocation = params.hiddenPolicyTagLocation;
            }
            // If a key is the primary key and hidePrimaryKey is true, hide that key - otherwise just the copy of the primary key field that would be in the id field / entity_id field in various tables would be hidden
            if ((key.keyName == tableSchema.primaryKey) && tableSchema.hidePrimaryKey) {
                key.hidden = true;
                key.hiddenPolicyTagLocation = params.hiddenPolicyTagLocation;
            }
        });
    });
    params.customEventSchema.forEach(customEvent => {
        // Set default value of key level hiddenPolicyTagLocation to match event source level hiddenPolicyTagLocation if not set explicitly and the field is actually hidden
        customEvent.keys.forEach(key => {
            if (key.hidden && !key.hiddenPolicyTagLocation) {
                key.hiddenPolicyTagLocation = params.hiddenPolicyTagLocation;
            }
        });
    });
    return params;
}

function dateRangesToDisableAssertionsNow(ranges, currentDate) {
    let disableAssertionsNow = false;
    ranges.forEach(range => {
        if (range.fromDate instanceof Date && range.toDate instanceof Date) {
            // range is between two dates already so no further processing required
        } else if (Number.isInteger(range.fromMonth) && Number.isInteger(range.fromDay) && Number.isInteger(range.toMonth) && Number.isInteger(range.toDay)) {
            range.fromDate = new Date(currentDate.getFullYear(), range.fromMonth - 1, range.fromDay); //setMonth() takes January as month 0
            range.toDate = new Date(currentDate.getFullYear(), range.toMonth - 1, range.toDay); //setMonth() takes January as month 0
            if (range.toMonth < range.fromMonth || ((range.toMonth == range.fromMonth) && (range.toDay < range.fromDay))) {
                //If the days of the year are the wrong way round e.g. "From 10th Sept to 9th Sept" or "From 1st Aug to 1st May"
                if (range.fromDate >= currentDate) {
                    //If the from day of the year is in the future
                    range.fromDate.setFullYear(currentDate.getFullYear() - 1);
                } else if (range.fromDate < currentDate) {
                    //If the from day is in the past
                    range.toDate.setFullYear(currentDate.getFullYear() + 1);
                }

            }
        } else {
            throw new Error(`dateRangesToDisableAssertionsNow contains invalid range: ${JSON.stringify(range)}`);
        }
        if (range.toDate < range.fromDate) {
            throw new Error(`toDate is after fromDate in range: ${JSON.stringify(range)}. If you didn't specify these parameters then please make a bug report.`);
        } else if (range.fromDate <= currentDate && range.toDate >= currentDate) {
            disableAssertionsNow = true;
        }
    });

    return disableAssertionsNow;
}

function attributionParamFields(params) {
    /* Generates SQL that creates fields which extract the value of each URL query parameter from the request_query ARRAY of STRUCTs, as long as that parameter's key is in the configuration parameter attributionParameters */
    var sqlToReturn = '';
    params.attributionParameters.forEach(param => {
        if (['occurred_at', 'event_type', 'environment', 'namespace', 'request_user_id', 'request_uuid', 'request_method', 'request_path', 'request_path_grouped', 'request_user_agent', 'request_referer', 'request_query', 'request_referer_query', 'response_content_type', 'response_status', 'anonymised_user_agent_and_ip', 'device_category', 'browser_name', 'browser_version', 'operating_system_name', 'operating_system_vendor', 'operating_system_version', 'newly_arrived', 'next_step'].includes(param)) {
            throw new Error(`'${param}' is already the name of a field included in the pageview_with_funnels_${params.eventSourceName} table generated by dfe-analytics-dataform automatically, so would produce a table with more than one column with the same name. Remove this field from attributionParamFields to prevent this error.`);
        } else {
            sqlToReturn += `IF(request_referer_domain IS NULL OR NOT REGEXP_CONTAINS(request_referer_domain, "${params.urlRegex}"), NULLIF((SELECT STRING_AGG(IF(STARTS_WITH(TO_JSON_STRING(value), '['), ARRAY_TO_STRING(JSON_VALUE_ARRAY(TO_JSON_STRING(value)), ','), JSON_VALUE(TO_JSON_STRING(value))), ',') FROM UNNEST(request_query) WHERE key = "${param}"),""), NULL) AS ${param},\n`;
        }
    })
    return sqlToReturn;
}

const attributionParamFieldMetadata = (params) => {
    return params.map(param => ({
        [param]: `Value of the ${param} URL parameter included in the web request at the beginning of this funnel (newly arrived traffic only)`
    }))
};


function getKeyColumns(keys) {
    return keys.filter(k => !k.historic).map(key => ({
        [key.alias || key.keyName]: {
            description: key.description,
            bigqueryPolicyTags: key.hidden && key.hiddenPolicyTagLocation ? [key.hiddenPolicyTagLocation] : []
        }
    }))
}

module.exports = {
    validateParams,
    setDefaultSchemaParameters,
    dateRangesToDisableAssertionsNow,
    attributionParamFields,
    attributionParamFieldMetadata,
    getKeyColumns,
    airbyteLegacyMergeEnabledFor,
    isDedupedSyncMode
}