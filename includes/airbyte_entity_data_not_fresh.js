module.exports = (params) => {
  if (!params.enableAirbyteSource) return null;

    return params.dataSchema

    // Only generate assertions for tables which have dataFreshnessDays configured
    .filter(tableSchema => tableSchema.dataFreshnessDays)
    // Generate a separate assertion with a different name for each entityname_latest_eventsourcename table called something like entityname_data_not_fresh_eventsourcename
    .map(tableSchema => {
      if (!Number.isInteger(tableSchema.dataFreshnessDays) || tableSchema.dataFreshnessDays < 1) {
        throw new Error(`dataFreshnessDays parameter for the ${tableSchema.entityTableName} entityTableName is not a positive integer.`);
      } else if (tableSchema.dataFreshnessDisableDuringRange && params.disableAssertionsNow) {
        // Don't return an assertion because it's disabled right now
      } else {
        return assert(
          tableSchema.entityTableName +
          "_airbyte_data_not_fresh_" +
          params.eventSourceName, {
          ...params.defaultConfig,
          description: "Fails if Airbyte has not delivered any rows to the " + tableSchema.entityTableName +
            " source table in the last " + tableSchema.dataFreshnessDays + " day(s), or if the table is empty."
        }
        ).tags([params.eventSourceName.toLowerCase(),  'airbyte'])
          .query(ctx =>
            "SELECT '" + tableSchema.entityTableName + "' AS entity_table_name, COUNT(*) AS rows_extracted_in_window FROM " +
                        "`" + params.bqProjectName + "." + params.airbyteConfig.datasetName + "." + tableSchema.entityTableName + "`" +
                        " WHERE _airbyte_extracted_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL " +
                        tableSchema.dataFreshnessDays +
                        " DAY)" +
                        " HAVING COUNT(*) = 0"
          )
      }
    })
}
