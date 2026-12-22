# dfe-analytics-dataform
Dataform package containing commonly used SQL functions and table definitions, for use with event data streamed to BigQuery using DfE-Digital/dfe-analytics: https://github.com/DFE-Digital/dfe-analytics.

As of v2.5.0, `dfe-analytics-dataform` also supports ingestion of entity data from [Airbyte](https://airbyte.com/) as a data source alongside the existing `dfe-analytics` event stream. To opt in to this feature, set `enableAirbyteSource: true`. By default, no Airbyte-related tables or assertions will be generated, and existing `dfe-analytics` processing will be unaffected.

## How to install
1. Set up your Dataform project - see [Google documentation](https://cloud.google.com/dataform/docs/overview).
2. Ensure that it is connected to your BigQuery project.
3. Ensure that it is synchronised with its own dedicated GitHub repository. Grant the Data Insights team (https://github.com/orgs/DFE-Digital/teams/data-insights) access to the newly created GitHub repository with the 'maintain' role.
4. Set up a production release configuration - see [Google documentation](https://cloud.google.com/dataform/docs/release-configurations).
5. Add the following line within the dependencies block of the package.json file in your Dataform project, replacing the Xs with the [latest version number of this package](https://github.com/DFE-Digital/dfe-analytics-dataform/releases).:
```
"dfe-analytics-dataform": "https://github.com/DFE-Digital/dfe-analytics-dataform/archive/refs/tags/vX.X.X.tar.gz"
```
It should now look something like:
```
{
    "dependencies": {
        "@dataform/core": "X.X.X",
        "dfe-analytics-dataform": "https://github.com/DFE-Digital/dfe-analytics-dataform/archive/refs/tags/vX.X.X.tar.gz"
    }
}
```
6. Click the 'Install Packages' button on the right hand side of the package.json screen. This will also update package-lock.json automatically.
7. Create a file called ```includes/data_functions.js``` containing the following line:
```
module.exports = require("dfe-analytics-dataform/includes/data_functions");
```
8. Create a second file called ```definitions/dfe_analytics_dataform.js``` that looks like the following:
```
const dfeAnalyticsDataform = require("dfe-analytics-dataform");

// Repeat the lines below for each and every events table you want dfe-analytics-dataform to process in your Dataform project - distinguish between them by giving each one a different eventSourceName. This will cause all the tables produced automatically by dfe-analytics-dataform to have your suffix included in them to allow users to tell the difference between them.
dfeAnalyticsDataform({
  eventSourceName: "Short name for your event source here - this might be a short name for your service, for example",
  bqEventsTableName: "Your BigQuery events table name here - usually just 'events'",
  urlRegex: "www.yourdomainname.gov.uk", // re-2 formatted regular expression to use to identify whether a URL is this service's own URL or an external one. If your service only has one domain name set this to 'www.yourdomainname.gov.uk' (without the protocol). If you have more than one use something like '(?i)(www.domain1.gov.uk|www.domain2.gov.uk|www.domain3.gov.uk)'
  expirationDays: false, // replace with the integer number of days you want to delete data in your BigQuery project after, or leave as false if you don't want to enforce a project-wide data retention schedule
  dataSchema: [{
    entityTableName: "Your entity table name here from your production database analytics.yml",
    description: "Description of this entity to include in metadata of denormalised tables produced for this entity.",
    keys: [{
      keyName: "Your string field name here",
      dataType: "string",
      description: "Description of this field to include in metadata here."
    }, {
      keyName: "Your boolean field name here",
      dataType: "boolean",
      description: "Description of this field to include in metadata here.",
      alias: "Name to give this field in queries"
    }, {
      keyName: "Your date field name here",
      dataType: "date",
      description: "Description of this field to include in metadata here."
    }]
  }]
});
```

9. Replace the values of the ```eventSourceName```, ```bqEventsTableName``` and ```urlRegex``` parameters in this file with the values you need. At this stage compilation errors are normal because you haven't yet run the pipeline for the first time, which creates the output dataset. You will do this later.

10. Execute the ```events_{eventSourceName}``` from your development workspace with the 'Full Refresh' option enabled. This may take some time to complete. See [Google documentation](https://cloud.google.com/dataform/docs/trigger-execution) for more information.

11. If you are using ```dfe-analytics``` (not ```dfe-analytics-dotnet```), do the same for the ```dataSchema``` parameter - a JSON value which specifies the schema of the tables and field names and types in your database which are being streamed to BigQuery. Don't include the ```id```, ```created_at``` and ```updated_at``` fields - they are included automatically. If you're starting from scratch, *don't* type this out. Instead, to save time, generate a blank ```dataSchema``` JSON to paste in to this file by running the ```...data_schema_latest``` query in Dataform (in the same way that you did in the previous step for the ```events``` table). You can do this by copying and pasting the output from the preview of the table this produces in BigQuery. This will automatically attempt to work out table names, field names and data types for each field using data streamed the previous day and today - although you might need to add in any tables that didn't have entity events streamed yesterday/today manually, or tweak some data types.

12. If you are using ```dfe-analytics-dotnet```, replace the entire ```dataSchema: [ ... ],``` parameter with ```transformEntityEvents: false,``` - since the .NET port of ```dfe-analytics``` does not yet stream entity events into BigQuery.

13. If you are using Airbyte, add the following parameters to your existing `dfeAnalyticsDataform()` configuration block in `definitions/dfe_analytics_dataform.js` to enable Airbyte processing:

```
dfeAnalyticsDataform({
  eventSourceName: "Short name for your event source here - this might be a short name for your service, for example",
  // ... your existing configuration ...

  enableAirbyteSource: true,
  airbyteConfig: {
    datasetName: "name of the BigQuery dataset that your Airbyte table is located in",
    tableSuffix: "_airbyte", 
    defaultPrimaryKeyField: "id",
  },
  airbyteHeartbeat: {
    datasetName: "name of the BigQuery dataset that your Airbyte Heartbeat table is located in",
    tableName: "name of your airbyte_heartbeat table, defaults to airbyte_heartbeat",
    freshnessHours: 12,
    disableFreshnessCheckDuringRange: false 
  },

  hasTimestamps: true,
  versionOrderBy: null, 
  airbyteSyncMode: "incremental_append", 

  airbyteReconciliation: { 
    enabled: false 
  },

  enabledAirbyteLegacyMerge: false, 
  airbyteLegacyMergeCutoff: null // required if enabledAirbyteLegacyMerge is true, 'YYYY-MM-DD'

  airbyteAudit: { 
    enabled: false,
    auditsTableName: "audit"
  },

  dataSchema: [{
    // ... your existing configuration ...
  }]
});
```
14. Airbyte modules reuse the same `dataSchema` configuration as the existing `dfe-analytics` pipeline. If you already have     a `dataSchema` configured, there is no need to create a new one. If you do not have one configured already, you will        need to add one.

15. In the unlikely event that your ```events``` table is stored in a different BigQuery project to the project named in your ```defaultDatabase``` parameter in your GCP Dataform release configuration, add the line ```bqProjectName: 'name_of_the_bigquery_project_your_events_table_is_in',``` just before the line which sets ```bqDatasetName``` parameter in ```dfe_analytics_dataform.js```.

16. If your ```events``` table is stored in a different dataset to the dataset configured in your GCP Dataform release configuration, add the line ```bqDatasetName: "name_of_the_bigquery_project_your_events_table_is_in",``` just before the line which sets ```bqDatasetName``` parameter in ```dfe_analytics_dataform.js```.

17. In the unlikely event that one or more of the tables in your database being streamed by ```dfe-analytics``` has a primary key that is not ```id```, add the line ```primaryKey: 'name_of_primary_key_for_this_table'``` to the element of the dataSchema that represents this table, alongside the ```entityTableName```.

18. If your ```dfe-analytics``` implementation uses the ```namespace``` field to distinguish between multiple interfaces or applications that result in data streamed to the same ```events``` table, add the line ```bqEventsTableNameSpace: 'your_namespace_here'``` after the line that sets the ```bqEventsTableName``` parameter. To use ```dfe-analytics-dataform``` with more than one ```bqEventsTableNameSpace```, call ```dfeAnalyticsDataform();``` once per value of ```namespace``` - this allows configuration options to differ between namespaces.

19. Commit your changes and merge to the ```main```/```master``` branch of the Github repository linked to your Dataform repository.

20. Leave your development workspace. Run a one-off [manual compilation](https://cloud.google.com/dataform/docs/release-configurations#manual-compilation) of your production release configuration.

21. Run a 'full refresh' execution of your entire pipeline using this release configuration, and resolve any configuration errors this flags (e.g. omissions made when specifying a ```dataSchema```).


## Additional configuration options
You may in addition to step 8 of the setup instructions wish to configure the following options by adding them to the JSON passed to the ```dfeAnalyticsDataform()``` JavaScript function.

- ```bqProjectName``` - name of the BigQuery project that your events table is located in. Defaults to the same BigQuery project configured in your GCP Dataform release configuration.
- ```bqDatasetName``` - name of the BigQuery dataset that your events table is located in. Defaults to the same BigQuery dataset configured in your GCP Dataform release configuration.
- ```bqEventsTableNameSpace``` - value of the ```namespace``` field in the ```events``` table to filter all data being transformed by before it enters the pipeline. Use this if your ```dfe-analytics``` implementation uses the ```namespace``` field to distinguish between multiple interfaces or applications that result in data streamed to the same ```events``` table in BigQuery. ```null``` by default. To use ```dfe-analytics-dataform``` with more than one ```bqEventsTableNameSpace```, call ```dfeAnalyticsDataform();``` once per possible value of ```namespace``` - this allows configuration options to differ between namespaces.
- ```transformEntityEvents``` - whether to generate queries that transform entity CRUD events into flattened tables. Boolean (```true``` or ```false```, without quotes). Defaults to ```true``` if not specified.
- ```customEventSchema``` - formatted similarly to ```dataSchema```. Used to configure transformation of ```dfe-analytics``` custom events. See "Updating your ```dataSchema``` and ```customEventSchema``` configurations" section below for details.
- ```hiddenPolicyTagLocation``` - a string, see section "Hidden fields" below.
- ```enableSessionTables``` - whether to generate the ```sessions``` and ```pageviews_with_funnels``` tables. Boolean (```true``` or ```false```, without quotes). Defaults to ```true``` if not specified.
- ```enableSessionDetailsTable``` - whether to generate the ```session_details``` table. Boolean (```true``` or ```false```, without quotes). Defaults to ```true``` if not specified.
- ```enableMonitoring``` - whether to send summary monitoring data to the monitoring.pipeline_snapshots table in the cross-service GCP project. Boolean (```true``` or ```false```, without quotes). Defaults to ```true``` if not specified.
- ```eventsDataFreshnessDays``` - number of days after which, if no new events have been received, the events_data_not_fresh assertion will fail to alert you to this. Defaults to ```1``` if not specified.
- ```eventsDataFreshnessDisableDuringRange``` - if set to ```true```, disables the events_data_not_fresh assertion if today's date is currently between one of the ranges in assertionDisableDuringDateRanges
- ```assertionDisableDuringDateRanges``` - an array of day or date ranges between which some assertions will be disabled if other parameters are set to disable them. Each range is a hash containing either the integer values fromDay, fromMonth, toDay and toMonth *or* the date values fromDate and toDate. Defaults to an approximation to school holidays each year: ```[{fromMonth: 7, fromDay: 25, toMonth: 9, toDay: 1}, {fromMonth: 3, fromDay: 29, toMonth: 4, toDay: 14}, {fromMonth: 12, fromDay: 22, toMonth: 1, toDay: 7}]```
- ```compareChecksums``` - ```true``` or ```false```. Defaults to ```false```. Enables a currently experimental assertion which fails if checksums and row counts in entity_table_check events do not match checksums and row counts in BigQuery 
- ```funnelDepth``` - number of steps forwards/backwards to analyse in pageview funnels - higher allows deeper analysis, lower reduces CPU usage and cost. Defaults to ```10``` if not specified.
- ```requestPathGroupingRegex``` - [re2](https://github.com/google/re2/wiki/Syntax)-formatted regular expression to replace with the string 'UID' when grouping web request paths in funnel analysis. Defaults to ```'[0-9a-zA-Z]*[0-9][0-9a-zA-Z]*'``` if not specified (i.e. replaces unbroken strings of alphanumeric characters that include one or more numeric characters with 'UID')
- ```dependencies``` - array of strings listing the names of Dataform datasets generated outside ```dfe-analytics-dataform``` which should be materialised before datasets generated by ```dfe-analytics-dataform```. Defaults to ```[]``` (an empty array) if not specified.
- ```attributionParameters``` - list of parameters to extract from the request query as individual fields in funnel analysis (for funnels which are new traffic to the site only). Defaults to ```['utm_source', 'utm_campaign', 'utm_medium', 'utm_content', 'gclid', 'gcsrc','fbclid','dclid','gad_source','ds_rl','gbraid','msclkid']``` if not specified.
- ```attributionDomainExclusionRegex``` - [re2](https://github.com/google/re2/wiki/Syntax)-formatted regular expression to use to detect domain names which should be excluded from attribution modelling - for example, the domain name of an authentication service which never constitutes an external referral to your service. Defaults to ```"(?i)(signin.education.gov.uk)"``` if not specified.
- ```socialRefererDomainRegex``` - [re2](https://github.com/google/re2/wiki/Syntax)-formatted regular expression to use to work out whether an HTTP referer's domain name is a social media site. Defaults to ```'(?i)(facebook|twitter|^t.co|linkedin|youtube|pinterest|quora|wechat|weibo|whatsapp|tumblr|reddit|x.com|instagram|tiktok|messenger|telegram|douyin|qq|qzone|josh|teams|skype|tieba|threads|viber|imo|xiaohongshu|line|picsart|bluesky)'``` if not specified.
- ```searchEngineRefererDomainRegex``` - [re2](https://github.com/google/re2/wiki/Syntax)-formatted regular expression to use to work out whether an HTTP referer's domain name is a search engine (regardless of whether paid or organic). Defaults to ```'(?i)(google|bing|yahoo|aol|ask.co|baidu|duckduckgo|dogpile|ecosia|entireweb|exalead|gigablast|hotbot|info.com|lycos|metacrawler|mojeek|qwant|searx|startpage|swisscows|webcrawler|yandex|yippy)'``` if not specified.
- ```disabled``` - ```true``` or ```false```. Defaults to ```false```. If set to ```true``` then calling the package will not do anything.
- ```webRequestEventExpirationDays``` - integer number of days after which ```dfe-analytics-dataform``` will delete web request events from your events tables, pageview table and sessions table
- - ```includeEventTags``` - whether to include the ```event_tags``` field in the ```events``` table. This field contains metadata tags associated with events. Boolean (```true``` or ```false```, without quotes). Defaults to ```false``` if not specified.

In addition to step 13 of the setup instructions, the following Airbyte-related options can be added to the JSON passed to the ```dfeAnalyticsDataform()``` JavaScript function:

```airbyteConfig``` - configuration block for Airbyte processing. Required when ```enableAirbyteSource``` is true. Contains:
- ```datasetName``` - name of the BigQuery dataset that Airbyte streams data into. Required when ```enableAirbyteSource``` is ```true```.
- ```tableSuffix``` - suffix appended to output table names to distinguish Airbyte tables from ```dfe-analytics``` tables. For example, if set to ```'_airbyte'``` and your entity is ```users```, the output tables will be named ```users_version_{eventSourceName}_airbyte``` and ```users_latest_{eventSourceName}_airbyte```. Defaults to ```'_airbyte'``` if not specified.
- ```defaultPrimaryKeyField``` - the default primary key field name used for all entities when reading from Airbyte source tables. Can be overridden on a per-entity basis by setting ```primaryKey``` in ```dataSchema```. Defaults to ```'id'``` if not specified.
- ```unavailableValuePlaceholder``` - the text your CDC connector sends instead of a value when a large column hasn't changed. Debezium sends ```'__debezium_unavailable_value'``` for unchanged TOAST columns (text, jsonb, bytea) when the Postgres table isn't set to ```REPLICA IDENTITY FULL```. The version tables replace it with the entity's previous value. Defaults to ```'__debezium_unavailable_value'``` if not specified.
- ```fieldUpdatesIncludeEntityColumns``` - boolean. Defaults to `false`. If `true`, every row in the Airbyte ```_field_updates_``` tables also gets the entity's columns (its `dataSchema` keys, plus `created_at`, and `updated_at` if the entity has timestamps) as they were straight after the update, like the ```dfe-analytics``` field updates tables. This makes the tables a lot wider.
- ```hasTimestamps``` - boolean. Defaults to `true`. Set to `false` if your Airbyte source tables do not have `updated_at` and `created_at` timestamp columns (e.g. for non-Rails services). When `false`, the version table is built without timestamp-based ordering.

```airbyteHeartbeat``` - configuration block for Airbyte heartbeat freshness monitoring. Contains the following parameters:
- ```freshnessHours``` - number of hours to wait before triggering an assertion failure, if no new data has been received from Airbyte. For example, if set to ```12```, the ```{eventSourceName}_airbyte_global_data_not_fresh``` assertion will fail if the heartbeat table has not been updated in the last 12 hours. Defaults to ```12``` if not specified.
- ```datasetName``` - name of the BigQuery dataset containing the Airbyte heartbeat table. Defaults to the value of ```airbyteConfig.datasetName``` if not specified.
- ```tableName``` - name of the Airbyte heartbeat table. Defaults to ```'airbyte_heartbeat'``` if not specified.
- ```disableFreshnessCheckDuringRange``` - ```true``` or ```false```. If set to ```true```, disables the heartbeat freshness check assertion when today's date falls within one of the date ranges specified in ```assertionDisableDuringDateRanges```. Defaults to ```false``` if not specified.

```airbyteReconciliation``` - optional configuration block to enable reconciliation of CDC deletion events missed during Airbyte outages. When enabled, detects completed Airbyte full-refresh snapshots by their LSN signature, infers which entities were absent from the snapshot, and soft-deletes them in the version table. Disabled by default. Contains the following parameters:
- ```enabled``` - ```true``` or ```false```. Defaults to ```false```. Set to ```true``` to enable the reconciliation pipeline for all entities in ```dataSchema```.
- ```minLiveFraction``` - number between 0 and 1. Defaults to ```0.8```. A snapshot must contain at least this fraction of live rows to qualify as a full refresh. Prevents partial syncs from being misclassified as full refreshes.
- ```maxDeleteFraction``` - number between 0 and 1. Defaults to ```0.2```. The circuit breaker trips if inferred deletions exceed this fraction of live rows, blocking the apply step. Prevents bulk transactions from being misclassified as full refreshes and causing mass deletions.
- ```minSnapshotAgeMinutes``` - integer number of minutes. Defaults to ```60```. Snapshots more recent than this are ignored as potentially still in-flight (resumable snapshots can span multiple syncs).
- ```detectionWindowDays``` - integer number of days. Defaults to ```7```. The lookback window used when scanning the Airbyte raw table for full-refresh signatures. Also used as a partition pruning hint to reduce scan cost.
- ```forceReconcileSnapshotLsn``` - string or null. Defaults to ```null```. One-shot circuit breaker override: set this to the LSN of a known legitimate large deletion, run the pipeline once, then remove it. The circuit breaker will not block apply for that specific snapshot.

```enabledAirbyteLegacyMerge``` - `true` or `false`. Defaults to `false`. When set to `true`, seeds the Airbyte version table with pre-cutoff version history from the legacy `bar_version_foo` dfe-analytics event-stream table. Useful when migrating from the dfe-analytics event-stream pipeline to Airbyte CDC and you want to preserve historic version history. Note: array-typed keys are not supported with legacy merge and will raise a compile-time error.

```airbyteLegacyMergeCutoff``` - date string (`'YYY-MM-DD'`). Only legacy rows with `valid_from` on or before this date are included in the merge. Required when `enabledAirbyteLegacyMerge` is `true`. Run as a full refresh the first time to seed the legacy data.

```airbyteSyncMode``` - the sync mode your Airbyte streams use. Either ```'incremental_append'``` or ```'incremental_append_deduped'```. Defaults to ```'incremental_append'``` if not specified. Can be overridden per entity by setting ```airbyteSyncMode``` in ```dataSchema```. Any other value causes a compilation error.
- ```'incremental_append'``` - Airbyte keeps a new row for every change, so full version history is built.
- ```'incremental_append_deduped'``` - Airbyte keeps only the latest row per primary key, so there is no history to build from. For entities using this mode, the following are **not** generated:
  - ```{entity}_version_{eventSourceName}_airbyte```
  - ```{entity}_latest_{eventSourceName}_airbyte```
  - ```{entity}_field_updates_{eventSourceName}_airbyte```
  - ```airbyteReconciliation``` tables and operations for that entity
  - legacy history merge (```enabledAirbyteLegacyMerge``` and ```includeLegacyHistory``` are ignored for that entity)
  - ```auditableType``` cannot be set on a deduped entity, because audit linkage writes to the version table. Doing so causes a compilation error. The ```_airbyte_data_not_fresh_``` assertion and the heartbeat freshness assertion still run. Query the Airbyte source table in ```airbyteConfig.datasetName``` directly for the current state of deduped entities.

When the legacy merge is on, the Airbyte ```_field_updates_``` tables handle the point where each entity moves from legacy to Airbyte versions (its first Airbyte version) differently from every other comparison. Legacy and Airbyte store some values differently (e.g. ```NULL``` vs ```''```, or codes vs labels), so comparing the last legacy version directly with the first Airbyte version would show changes that never happened. Instead, the last legacy version is compared with legacy's own copy of that same database write (the "echo": a legacy version recorded a few milliseconds after the first Airbyte version, which the version model drops as a duplicate but which is still in the legacy version table). Both sides are then in legacy format, so only real changes show up, dated at the first Airbyte version. Where legacy has no echo (legacy never saw that write, or the first Airbyte version is just the snapshot taken around the cutoff), that comparison is skipped. All other comparisons are unchanged: legacy vs legacy before that point, Airbyte vs Airbyte after it. Because both sides of that comparison come from legacy, ```new_value``` on those rows is the legacy value, so fields stored differently in Airbyte (e.g. codes vs labels) show the legacy form there rather than the Airbyte one. This matches legacy's own field updates rather than improving on them, so if legacy had missed a change before that write, it shows up at the echo, as it did in legacy.

## Updating to a new version
Users are notified through internal channels when a new version of ```dfe-analytics-dataform``` is released. To update:
1. In your Dataform project, modify your ```package.json``` file to change the version number in this line from the version number you are currently using to the version number you wish to update to:
```
"dfe-analytics-dataform": "https://github.com/DFE-Digital/dfe-analytics-dataform/archive/refs/tags/vX.Y.Z.tar.gz"
```
2. Click on 'Install packages' on the right hand side of this screen in Dataform.
3. Commit and merge your changes to your main/master branch.
4. Read the [release notes](https://github.com/DFE-Digital/dfe-analytics-dataform/releases) provided for each new release between the release you were using and the release you are updating to. These may include additional instructions to follow to update to this version - for example, running a full refresh on particular tables. Follow these instructions for all these releases, in the order that they were released.
5. If you haven't already run the whole pipeline in the previous step, run the whole pipeline now in Dataform. A full refresh should not be required unless specified in the release notes.
6. Ensure you - and your colleagues - pull the latest version of your code from Github and click 'Install packages' in every Dataform development workspace.

## Updating your ```dataSchema``` and ```customEventSchema``` configurations
Update your ```dataSchema``` configuration whenever you wish to change the form that data is transformed into in any of the flattened entity tables generated by ```dfe-analytics-dataform```.

Update your ```customEventSchema``` configuration whenever you wish to transform dfe-analytics custom events into a flattened table for each custom event type.

Once you have updated your dataSchema, commit your changes, merge to main/master and then re-run your pipeline in Dataform.

If you update your ```customEventSchema```, this pipeline run must 'full refresh' the relevant incremental tables in Dataform. See [Dataform documentation](https://cloud.google.com/dataform/docs/incremental-tables) for more information.

### Format
```dataSchema``` is a JSON array of objects: ```dataSchema: [{}, {}, {}...]```. Each of these objects represents a table in your schema. It has the following attributes:
- ```entityTableName```* - the name of the table in your database; a string; mandatory
- ```description``` - a meta description of the table, which can be a blank string: ```''```; mandatory
- ```keys``` - an array of objects which determines how ```dfe-analytics-dataform``` will transform each of the fields in the table. Each table listed within ```dataSchema``` has its own ```keys``` i.e. : ```dataSchema: [{entityTableName: '', description: '', keys: {}}, {entityTableName: '', description: '', keys: {}}, {entityTableName: '', description: '', keys: {}}...]```.
- ```primaryKey```* - optional; if the table has a primary key that is not ```id```, then this should contain the name of the field that is the primary key, if it is not ```'id'```.
- ```hidePrimaryKey```* - boolean, see section "Hidden fields" below
- ```dataFreshnessDays``` - optional; if set, creates an assertion which fails if no Create, Update or Delete events have been received in the last ```dataFreshnessDays``` days for this entity.
- ```dataFreshnessDisableDuringRange``` - optional; if set to ```true```, disables this assertion if today's date is currently between one of the ranges in ```assertionDisableDuringDateRanges```
- ```materialisation```* - optional; may be ```'view'``` or ```'table'```. Defaults to 'table' if not set. Determines whether the ```entity_version```, ```entity_latest``` and ```entity_field_updates``` tables for this entity will be materialised by Dataform as views or tables. Recommended usage is to set this to ```'table'``` if these tables will be used more than once a day, or ```'view'``` if not to save query costs.
- ```expirationDays``` - optional; integer number of days after which entity events for this table, or custom events with type, will be deleted.
- - ```airbyteSyncMode```* - optional; ```'incremental_append'``` or ```'incremental_append_deduped'```. Overrides the top-level ```airbyteSyncMode``` for this entity. Only applies to Airbyte pipelines. See "Additional configuration options" above.

Each object within each table's set of ```keys``` determines how ```dfe-analytics-dataform``` will transform a field within a table in your schema. It has the following attributes:
- ```keyName``` - name of the field in your database; mandatory
- ```dataType``` - determines the output data type for this field, which can be ```'string'```, ```'boolean'```, ```'integer'```, ```'float'```, ```'date'```, ```'timestamp'``` or ```'integer_array'```, but defaults to ```'string'``` if not present)
- ```isArray``` - ```true``` or ```false```; defaults to ```false```. If ```true``` then the data type will be a ```REPEATED``` field of data type ```dataType```. May not be used with ```dataType: 'integer_array'```.),
- ```description``` - a meta description of the field
- ```hidden``` - a boolean, see section "Hidden fields" below
- ```hiddenPolicyTagLocation``` - a string, see section "Hidden fields" below
- ```alias``` - a name to give the field in outputs instead of ```keyName```
- ```pastKeyNames``` - an array of strings, see section "Retaining access to data in renamed fields" below
- ```historic``` - a boolean, see section "Retaining access to historic fields" below
- ```foreignKeyName``` - a string, see section "Primary and foreign key constraints" below
- ```foreignKeyTable``` - a string, see section "Primary and foreign key constraints" below
- ```valueMappings``` - an object mapping raw integer enum codes to string labels, e.g. `{ 0: 'draft', 1: 'published', 2: 'archived' }`. Only valid when `dataType` is `'string'`. When configured, a `CASE` expression is applied at transformation time; unknown values fall through to the raw string value. A non-blocking assertion `bar_airbyte_enum_mapping_assertions_foo` is generated to check all source values are covered. Only applies to Airbyte pipelines.

An example of a ```dataSchema``` is included in the installation instructions above and in [example.js](https://github.com/DFE-Digital/dfe-analytics-dataform/blob/master/definitions/example.js).

```customEventSchema``` shares the same format, except that parameters marked with an asterisk (*) above are not supported for custom events, and the ```eventType``` parameter must also be specified - this is the ```event_type``` of custom events configured in dfe-analytics.

### Detecting times when you *must* update the ```dataSchema```
You must update ```dataSchema``` whenever a field or table is added or removed from your ```dfe-analytics``` ```analytics.yml``` file (often because it has been added or removed from your database), changes data type (for example, from ```timestamp``` to ```date```), or changes name.

dfe-analytics-dataform contains 2 [assertions](https://cloud.google.com/dataform/docs/assertions) which will cause your scheduled pipeline runs in Dataform to fail if:
- Data has been received about an entity in the database that is missing a field it was expecting. This failure will generate an error and prevent further queries in your pipeline from running.
- Data has been received about an entity in the database that contains a field (or entire table) it was not expecting. This failure will generate an error but will *not* prevent further queries in your pipeline from running. However, the new field(s) or table will not be included in ```dfe-analytics-dataform``` output until you update your configuration, and the error will continue to reoccur. 

The output from the assertions in the run logs for the failed run in Dataform will list which field(s) and/or tables are missing or new. You may also wish to check with the rest of your team that the fields you are adding or removing are fields that they were expecting to start or stop streaming, rather than being unexpected behaviour.

In either case, you should update your ```dataSchema``` configuration in ```dfe_analytics_dataform.js``` in Dataform to add or remove configuration for that field, following the JSON format above.

You should not usually need to run a full refresh in this scenario. The only exception to this is if you have added, removed or updated the ```primaryKey``` attribute for a table in the ```dataSchema```. If you have done this then you will need to run a full refresh on the ```entity_version``` table in Dataform.

```dfe-analytics-dataform``` will not require you to update ```customEventSchema```. However, if your custom event schema changes you may wish to update ```customEventSchema``` to match.

### Retaining access to data in renamed fields
If a field in your database or custom event has been renamed one or more times, and if the data type of that field has not changed, you may merge data from that field stored under its previous names by adding the configuration ```pastKeyNames: ['past_key_name_1','past_key_name_2']``` to the key configuration for that field. The value of that field will be handled as if it were called ```keyName``` if a field with that name is present. If it is not present then the value will be set to the first value in ```pastKeyNames```. If no field with that name is present then the value will be set to the second value in ```pastKeyNames```, and so on. (Behind the scenes, this functions as a SQL ```COALESCE()```.)

### Retaining access to historic fields
If a field used to be included in custom event data or streamed entity event data for a particular table, but is no longer streamed, you may retain access to that data in historic versions of entities/events in that table by adding the configuration ```historic: true``` to the key configuration for that field.

This may be useful if a field has been deleted from a table in the database or custom event, but you wish to continue to analyse past versions of that table/event which do contain that field, or changes between past versions of that table/event. For entities, the field will contain a ```NULL``` value for the latest version of the table.

### Monitoring and correcting incomplete entity data received from ```dfe-analytics```
On rare occasions an entity in the application database may be created, updated or deleted, but no event streamed to your events table. This will result in missing or out of date data in tables generated by ```dfe-analytics```.

To detect incomplete or out of date tables, follow ```dfe-analytics``` documentation to enable nightly checksums to be streamed to your events table and set the ```compareChecksums: true``` parameter in the JSON passed to ```dfeAnalyticsDataform()```. If the entity event stream in BigQuery appears to be missing, then the checksum in the event will not match the checksum calculated from the entity event stream in BigQuery. This will cause the ```foo_entity_ids_do_not_match``` assertion generated by ```dfe-analytics-dataform``` to fail.

To monitor whether tables have been loaded accurately, query the ```entity_table_check_scheduled``` table in your output dataset. To monitor whether imports have completed accurately, query the ```entity_table_check_import``` table in your output dataset.

To correct incomplete or out of date tables, ask your developers to follow ```dfe-analytics``` documentation to import the latest table contents to BigQuery. It is recommended that you limit this import to tables where checksums do not match.

An import will also cause ```dfe-analytics-dataform``` to correct occasions when there is no entity deletion event present in the events table for entities which have in fact been deleted from the application database. Entities with IDs which were not included in the import but which still exist as latest versions of the entity in the event stream will be assumed to have been deleted at the time that the checksum for the earliest complete import that did not contain the entity was calculated.

Unless ```enableMonitoring: false``` is set, ```dfe-analytics-dataform``` will automatically send a small packet of summary monitoring data to the ```monitoring.pipeline_snapshots``` table in the cross-service GCP project. This will include details of how many tables in your project have matching checksums, and how many rows are missing/extra in BigQuery when compared to the database.

Similar monitoring for custom event data is not supported because there is no source database which this data can be compared to.

When Airbyte is enabled, a separate freshness check is available via the heartbeat table. If the Airbyte heartbeat table has not been updated within the configured ```freshnessHours``` (in ```airbyteHeartbeat```), the ```{eventSourceName}_airbyte_global_data_not_fresh``` assertion will fail.

### Hidden fields
```dfe-analytics-dataform``` is intended for use with the ```dfe-analytics``` Ruby gem. When used together they have the capability to use [BigQuery column-level access control](https://cloud.google.com/bigquery/docs/column-level-security-intro) to restrict access to certain 'hidden' fields. ```dfe-analytics``` is responsible for ensuring that hidden fields are streamed into the ```hidden_data``` field in your events table, while ```dfe-analytics-dataform``` is responsible for ensuring that data in that field remains hidden once it has been transformed into the other tables generated by ```dfe-analytics-dataform```. If your Dataform pipeline transforms hidden data into fields in other tables which you also wish to hide, you are responsible for attaching policy tags to these fields. Google provides [documentation](https://cloud.google.com/dataform/docs/policy-tags) describing how to do this.

To use hidden field functionality in ```dfe-analytics-dataform``` effectively, you must first:
1. Set up IAM roles and policy tags in your GCP project, and attach the policy tags to the correct field in your events table, following the instructions documented [here](https://github.com/DFE-Digital/dfe-analytics/blob/main/docs/google_cloud_bigquery_setup.md).
2. Configure ```dfe-analytics``` to treat the desired fields as hidden by listing them in your application's ```config/analytics_hidden_pii.yml``` file as described [here](https://github.com/DFE-Digital/dfe-analytics/tree/main?tab=readme-ov-file#4-send-database-events).

You must then configure the following ```dfe-analytics-dataform``` parameters as appropriate:
- ```hiddenPolicyTagLocation``` - string; optional; top level or key level. The location of a policy tag that you wish to attach to hidden fields, for example projects/your-project-name/locations/europe-west2/taxonomies/your-taxonomy-id/policyTags/your-policy-tag-id. You must set this as a top level parameter when you call ```dfeAnalyticsDataform()```. You may in addition set this at key level for fields to override this value - for example, if you want to set specific data masking rules on particular fields. You may not override this parameter at key level for fields that are not your primary key, or ```created_at``` or ```updated_at```. If not set then no fields will be hidden.
- ```hidePrimaryKey``` - boolean; optional; table level. If ```true``` the primary key for this table will have the policy tag at ```hiddenPolicyTagLocation``` attached to it. The primary key is ```id``` by default, but may be configured via the table-level ```primaryKey``` parameter. Not supported for custom events as they do not have primary keys.
- ```hidden``` - boolean; optional; key level. Set this to ```true``` for an individual key within a table or custom event to ensure that this field has a policy tag attached to it.

dfe-analytics-dataform also contains two assertions which will fail and alert you when the data being streamed into the ```data``` and ```hidden_data``` fields in the ```events``` table does not match the configuration specified in the parameters above:
- ```hidden_pii_configuration_does_not_match_entity_events_streamed_yesterday``` will fail when events were streamed since the beginning of yesterday which did not match your hidden field configuration. To prevent this failure, change your ```dfe-analytics``` configuration (analytics_hidden_pii.yml file) and/or your ```dfe-analytics-dataform``` configuration (parameters above) so that they match.
- ```hidden_pii_configuration_does_not_match_sample_of_historic_entity_events_streamed``` will fail when some events in a sample representing 1% of historic events did not match your hidden field configuration. To prevent this failure, update these events to migrate the fields in ```data``` into ```hidden_data``` using the ```your-eventSourceName-here_migrate_historic_events_to_current_hidden_pii_configuration``` stored procedure which ```dfe-analytics-dataform``` will create in your Dataform output dataset.

If either of these assertions fail, most tables generated by ```dfe-analytics-dataform``` will not be updated. This is essential to ensure that data hidden fields is not copied into non-hidden fields in other tables generated by ```dfe-analytics-dataform```.

When Airbyte is enabled, the ```{entity}_airbyte_fields_not_in_schema_{eventSourceName}``` assertion serves a similar purpose — it blocks the pipeline if any field in the Airbyte source table has not been explicitly classified with ```hidden: true``` or ```hidden: false``` in your ```dataSchema```. This prevents accidental exposure of sensitive data through the Airbyte output tables.

#### Hiding fields in tables *not* managed by ```dfe-analytics-dataform```
```dfe-analytics-dataform``` is only capable of hiding fields in tables that it generates. If data is present in other tables in your BigQuery project, you must ensure that the correct policy tag is attached to these fields.

Google provides [documentation](https://cloud.google.com/dataform/docs/policy-tags) describing how to do this for tables generated by Dataform (but not by ```dfe-analytics-dataform```).

To locate fields in your GCP project which have names which indicate that they may be human-readable Personally Identifiable Information (PII) or GDPR special category data, you may wish to execute [this shell script](https://github.com/DFE-Digital/teacher-services-analytics-cloud/blob/main/scripts/bq-assurance/pii-06-scan-for-sensitive-pii.sh) in the GCP cloud console, from your local machine or within a Github codespace. This will identify all field names anywhere within your GCP project (except datasets beginning ```dataform``` other than the ```dataform``` dataset itself, because these are likely Dataform development or assertion datasets) which contain the patterns ```email```, ```name```, ```dob```, ```birth```, ```national```, ```insurance```, ```trn```, ```phone```, ```postcode```, ```address```, ```mobile```, ```passport```, ```driv```, ```ethni```, ```religio```, ```union```, ```sex```, ```gender```, ```orientation``` or ```disabilit``` (case insensitive), but do not have a policy tag attached.

### Primary and foreign key constraints
```dfe-analytics-dataform``` automatically applies BigQuery primary key constraints to either the ```id``` field or the field set to be the primary key with the table level ```primaryKey``` parameter.

Optionally it also allows configuration of BigQuery foreign key constraints.

These constraints may accelerate ```JOIN``` performance. See [here](https://cloud.google.com/blog/products/data-analytics/join-optimizations-with-bigquery-primary-and-foreign-keys) for more information.

To configure these, add parameters to the configuration for that key in your dataSchema so that it looks like:
```
    {
      keyName: "other_thing_id",
      dataType: "string",
      description: "Description of this field to include in metadata here.",
      foreignKeyTable: "other_things", // The name of the table the other_thing_id foreign key in this table relates *to* in your application database
      foreignKeyName: "other_thing_id" // The name of the primary key in the foreignKeyTable table the other_thing_id foreign key relates to.
    }
```

If ```foreignKeyName``` is omitted, it defaults to ```id```.

### Data retention schedules
To configure a data retention schedule for data processed by ```dfe-analytics-dataform``` add expirationDays and/or ```webRequestEventExpirationDays``` parameter(s) to your ```dfeAnalyticsDataform()``` in Dataform as in the following example:

```
dfeAnalyticsDataform({
  eventSourceName: "patent-a-biscuit-type",
  bqEventsTableName: "events",
  urlRegex: "www.patent-a-biscuit-type.gov.uk",
  expirationDays: 2555, // set to the integer number of days you want to delete data in your BigQuery project after, or leave as false if you don't want to enforce a project-wide data retention schedule
  webRequestEventExpirationDays: 365, // set to the integer number of days you want to delete web requests in your events table after
  dataSchema: [{
    entityTableName: "biscuit_types",
    expirationDays: 365, // set to the integer number of days you want to delete entity events for this entityTableName after
    keys: [{
      keyName: "name",
      dataType: "string"
    }, {
      keyName: "contains_chocolate",
      dataType: "boolean"
    }, {
      keyName: "inventor_email_address",
      dataType: "date"
    }]
  }],
  customEventSchema: [{
    eventType: "view_picture",
    expirationDays: 365, // set to the integer number of days you want to delete custom events for this eventType after
    keys: [{
      keyName: "biscuit_type_id",
      dataType: "string"
    }]
  }]
});
```

If a data retention schedule has been configured via the top-level, custom event-level or entity-level ```expirationDays``` parameter and/or ```webRequestEventExpirationDays``` parameter, ```dfe-analytics-dataform``` will delete data in tables generated by ```dfe-analytics-dataform``` to the extent that it is possible to prove that the data was last updated the appropriate number of days ago. This includes deleting:
- Events in the source events table or output events table which are older than ```expirationDays```, which are entity create/update/delete/import events for an entity which are older than ```expirationDays``` for that entity, or which are custom events which are older than ```expirationDays``` for that custom event type, or which are web request events which are older than ```webRequestEventExpirationDays```
- Versions of entities in the ```entity_version``` table which are older than either the top-level or entity-level ```expirationDays``` parameter (whichever is more recent)
- Updates to fields and versions of entities in the flattened entity field updates, version and latest tables which are older than either the top-level or entity-level ```expirationDays``` parameter (whichever is more recent)
- Custom events in flattened custom events tables which are older than either the top-level or custom event-level ```expirationDays``` parameter (whichever is more recent)
- Pageviews and sessions in the ```pageview_with_funnels```, ```sessions``` and ```session_details``` tables which are older than ```expirationDays``` or ```webRequestEventExpirationDays``` (whichever is more recent)
- Checksum calculations in the ```entity_table_check_import``` and ```entity_table_check_scheduled``` tables which are older than ```expirationDays```
- When Airbyte is enabled, versions in the Airbyte ```_version``` tables which are older than either the top-level or entity-level ```expirationDays``` parameter (whichever is more recent)

Where possible deletion occurs via means of partition or table expiry to ensure that data deletion occurs even if the Dataform pipeline does not run. If this is not possible then in many cases tables are recreated from source each night, which has the effect of deleting data where it has been deleted from source. In the remaining cases ```dfe-analytics-dataform``` will run ```DELETE``` DML statements to achieve this. 

## Tables, assertions, and declarations this will create
For each occurrence of ```dfeAnalyticsDataform()``` in ```definitions/dfe_analytics_dataform.js``` this package will create the following automatically in your Dataform project. You can view and manage these within the Dataform UI by opening ```definitions/dfe_analytics_dataform.js```.

The names of these will vary depending on the ```eventSourceName``` you have specified. For example if your ```eventSourceName``` was ```foo``` then the following will be created:
- An incremental table called ```events_foo```, which you can access within a Dataform declaration using something like ```SELECT * FROM ${ref("events_foo")}```. This table will include all the events ```dfe-analytics``` streamed into the raw events table, filtered by namespace (if you configured this). It will also include details of the browser and operating system of the user who caused these events to be streamed, and will attach web request data (like the request path) to all events in the table, not just the web requests.
- An assertion called ```foo_events_data_not_fresh``` which will fail if no new events have been streamed in the last day (or number of days specified in your ```eventsDataFreshnessDays``` parameter).
- An incremental table called ```foo_entity_version```, containing each version of every entity in the database over time, with a ```valid_from``` and ```valid_to``` timestamp.
- A table called ```foo_data_schema_json_latest```, which is a default dataSchema JSON you could use to get started specifying this in dfe_analytics_dataform.js
- For each ```entityTableName``` you specified in ```dataSchema``` like ```bar```, tables or views (depending on the ```materialisation``` set) called something like ```bar_version_foo``` and ```bar_latest_foo```. ```bar_version_foo``` is a denormalised ('flattened') version of ```foo_version```, flattened according to the schema for ```foo``` you specified in ```dataSchema```. ```bar_latest_foo``` is the same as ```bar_version_foo``` except that it only includes the latest version of each entity (i.e. with ```valid_to IS NULL```). Both tables and fields within them will have metadata set to match the descriptions set in ```dataSchema```.
- For each ```eventType``` you specified in ```customEventSchema``` like ```bar```, an incremental table called something like ```bar_foo```. ```bar_foo``` is a denormalised ('flattened') version of ```events_foo```, flattened according to the schema for ```foo``` you specified in ```customEventSchema```. Metadata will be set to match the descriptions set in ```customEventSchema```.
- Table valued functions called something like ```bar_at_foo``` which can be used to generate a past version of a table at a specified timestamp.
- If you have configured an entity-level data freshness assertion by including an entity-level ```dataFreshnessDays``` parameter in your ```dataSchema```, an assertion called something like ```bar_data_not_fresh_foo``` which fails if no new Create, Update or Delete events have been received in the last ```dataFreshnessDays``` days.
- If you have set ```compareChecksums: true```, an assertion called something like ```foo_entity_ids_do_not_match``` which fails if a checksum or a row count in an ```entity_table_check``` event streamed yesterday does not match the corresponding checksum and/or row count in the corresponding data in BigQuery.
- An assertion called something like ```foo_entity_import_ids_do_not_match``` which fails if a checksum or a row count in an ```import_entity_table_check``` event streamed yesterday does not match the corresponding checksum and/or row count in the corresponding batch of import events.
- Tables called ```entity_table_check_import_foo``` and ```entity_table_check_scheduled_foo``` which allow you to monitor data load completeness by comparing checksums and row counts sent from ```dfe-analytics``` to checksums and row counts calculated from your events table.
- Assertions to help spot when your ```dataSchema``` has become out of date or has a problem. These will tell you if ```foo_entities_are_missing_expected_fields``` or if ```foo_unhandled_field_or_entity_is_being_streamed```. The former will halt your pipeline from executing, while the latter will just alert you to the assertion failure.
- A table called ```foo_entity_field_updates```, which contains one row for each time a field was updated for any entity that is streamed as events from the database, setting out the name of the field, the previous value of the field and the new value of the field. Entity deletions and updates to any ```updated_at``` fields are not included, but ```NULL``` values are.
- For each ```entityTableName``` you specified in ```dataSchema``` like ```bar```, a table called something like ```bar_field_updates_foo```. ```bar_field_updates_foo``` is a denormalised ('flattened') version of ```foo_entity_field_updates```, filtered down to the entity ```bar```, and with the new and previous values of that entity flattened according to the schema for ```foo``` you specified in ```dataSchema```. Fields will have metadata set to match the descriptions set in ```dataSchema```.
- An incremental table called ```pageview_with_funnels_foo```, which contains pageview events from the events table, along with two ARRAYs of STRUCTs containing a number of pageviews in either direction for use in funnel analysis. This number of pageviews is determined by the ```funnelDepth``` parameter you may optionally call ```dfeAnalyticsDataform()``` with. By default ```funnelDepth``` is 10. Disabled if ```enableSessionTables``` is ```false```.
- A table called ```sessions_foo```, which contains rows representing user sessions with attribution fields (e.g. medium, referer_domain) for each session. Includes the session_started_at and next_session_started_at timestamps to allow attribution modelling of a goal conversion that occurred between those timestamps. Disabled if ```enableSessionTables``` is ```false```.
- A table called ```sessions_details_foo```, which contains rows representing user sessions with attribution fields (e.g. medium, referer_domain) for each session and an array of page views that occurred within the session. This table uses the Google Analytics definition of a session: A session is a group of user interactions with the website that that occur continuously without a break of more than 30 minutes of inactivity or until the user navigates away from the site. Disabled if ```enableSessionDetailsTable``` is false.
- A table called ```dfe_analytics_configuration_foo``` which contains details of the configuration of ```dfe-analytics``` for ```foo``` over time, with ```valid_from``` and ```valid_to``` fields
- A stored procedure called ```migrate_foo_historic_events_to_current_hidden_pii_configuration``` in your output Dataform dataset. You can invoke this to migrate past entity CRUD/import events to ensure that fields in the ```data``` and ```hidden_data``` arrays in your source events table and ```events_foo``` table are in the array field that matches the hidden field configuration in your ```dataSchema```.
- Assertions called ```foo_hidden_pii_configuration_does_not_match_entity_events_streamed_yesterday``` and ```foo_hidden_pii_configuration_does_not_match_sample_of_historic_entity_events_streamed```. See section "Hidden fields" above for more information.
- An assertion called ```foo_entities_have_not_been_backfilled``` which fails if no ```import_entity_table_check``` or ```import_entity``` events exist in the source events table for a particular ```entity_table_name``` configured in ```dataSchema```. Likely causes of this are not running an import as part of ```dfe-analytics``` installation, not running an import on a newly created table in the application database, or deletion of the latest import of the table due to enforcement of a data retention schedule

### Additional tables and assertions created when Airbyte is enabled

When ```enableAirbyteSource: true``` is set, the following additional tables and assertions are created for each entity in your ```dataSchema```. For example if your ```eventSourceName``` is ```foo``` and you have an entity ```bar```:

- An incremental table called ```bar_version_foo_airbyte```, containing the version history of the ```bar``` entity derived from Airbyte. Includes ```valid_from```, ```valid_to```, ```is_current```, ```is_deleted```, and ```version_number``` fields.
- A table (or view, depending on ```materialisation```) called ```bar_latest_foo_airbyte```, containing only the current, non-deleted version of each ```bar``` entity, sourced from the version table.
- An assertion called ```bar_airbyte_fields_not_in_schema_foo``` which **blocks** the version and latest tables if the Airbyte source table contains columns not configured in ```dataSchema```. You must add any new fields to your ```dataSchema``` with an explicit ```hidden: true``` or ```hidden: false``` classification to unblock the pipeline.
- An assertion called ```bar_airbyte_schema_fields_missing_from_source_foo``` which fails (but does **not** block the pipeline) if fields configured in ```dataSchema``` are missing from the Airbyte source table. This alerts you to schema drift.
- If you have configured an entity-level ```dataFreshnessDays``` parameter, an assertion called ```bar_airbyte_data_not_fresh_foo``` which fails if no data has been received for this entity within the configured number of days.
- An assertion called ```foo_airbyte_global_data_not_fresh``` which fails if the Airbyte heartbeat table has not been updated within the configured ```freshnessHours```.
- A table called `bar_field_updates_foo_airbyte`, which contains one row for each time a field was updated on a `bar` entity in the Airbyte pipeline, giving the field name (`key_updated`), its previous value and its new value. Derived from the `bar_version_foo_airbyte` table by comparing each version to the one immediately before it. 
> Note: CDC data carries no web request context, so `event_type`, `request_*`, `response_*`, device/browser and `anonymised_user_agent_and_ip` columns are not included. Generated automatically for all Airbyte pipelines - no configuration changes needed. 
> If an entity has no trackable keys (i.e. all keys are `historic` or only the primary key is configured), no table is published for that entity.
- An assertion called `bar_airbyte_enum_mapping_assertions_foo` which checks that all raw integer enum values in the Airbyte source table are covered by the `valueMappings` configured for that key in `dataSchema`. This assertion is non-blocking.

Both `dfe-analytics` and Airbyte tables coexist in the same Dataform project. Airbyte output tables are distinguished by the ```_airbyte``` suffix (or the value of ```tableSuffix```) and tagged with ```'airbyte'``` in Dataform.

When ```airbyteReconciliation.enabled: true``` is set, the following additional actions are created for each entity ```bar``` with source ```foo```:

- A table called ```bar_airbyte_full_refreshes_foo```, which detects completed Airbyte full-refresh snapshots for the ```bar``` entity by their LSN signature (a full refresh emits the entire table under a single LSN with zero deletes).
- An incremental table called ```bar_airbyte_reconciliation_deletes_foo```, an append-only audit log of ```bar``` entities inferred as deleted because they were absent from the latest full refresh. This table is ```protected``` — it survives a version table full refresh, so reconciled deletions are not accidentally resurrected.
- An assertion called ```bar_airbyte_reconciliation_exceeds_safe_delete_volume_foo```, a circuit breaker that blocks the apply step if pending inferred deletions exceed ```airbyteReconciliation.maxDeleteFraction``` of live rows. This prevents bulk transactions that mimic a full-refresh signature from causing mass deletions.
- An operation called ```bar_airbyte_reconciliation_apply_foo```, which applies the inferred deletions to the version table by closing the last live version of each deleted entity (sets ```valid_to```, ```deleted_at```, ```is_current = FALSE```, ```is_deleted = TRUE```). This step only runs if the circuit breaker assertion passes. The ```bar_latest_foo_airbyte``` table depends on this operation when reconciliation is enabled, so it always reads fully reconciled data.

**On first enable**, ```bar_airbyte_full_refreshes_foo``` will be empty until a full refresh is detected within ```detectionWindowDays```. No deletions will be applied during this window — verify the table is populating before relying on reconciled data.

**If the circuit breaker trips** on a known legitimate large deletion, set ```forceReconcileSnapshotLsn``` to the relevant LSN, run the pipeline once, then remove it.

## Test framework
Tests with the jest framework are filed in the `tests` folder

Test are run locally using `npm run test` to run all tests and `npm run test <file>` to run a single test file.

The tests were written retrospectively, going forwards all new functions should have a matching test.

The tests follow a basic pattern. Most of the functions return an SQl query, accepting variable arguments and occasionally a boolean logic gate.

# Setup
```
// require or mock functions
const dataFunctions = require('../includes/data_functions');

// describe the function to be tested
describe('stringToIntegerArray', () => {
  it('should generate the correct SQL query for a valid input string', () => {
    // Provide arguments
    const input = '[3,75,2,1]';
    // Provide the expected result, this can be deduced from either the actual
    // function under test, or by running the test file itself which calls the
    // function as below, then has an expect(result).toBe(expected) call.
    // If the result does not match, the test output will provide the SQL for 
    // comparison. 
    const expectedSQL = `ARRAY(
    SELECT
      step_int
    FROM
      (
        SELECT
          SAFE_CAST(step AS INT64) AS step_int
        FROM
          UNNEST(
            SPLIT(
              TRIM(
                ${input},
                "[]"
              ),
              ","
            )
          ) AS step
      )
    WHERE
      step_int IS NOT NULL
  )`;
    // call the function
    const result = dataFunctions.stringToIntegerArray(input);
    // check the expectation is true
    expect(result).toBe(expectedSQL);
  });
  ```
Full documentation can be found at [Jest](https://jestjs.io/) 

