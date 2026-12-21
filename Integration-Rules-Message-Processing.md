In the Integration Rules scenario, Vault Spark allows developers to use the Vault Java SDK to send and receive messages from one Vault (the source) to another (the target), whilst transforming the message on route using **Integration Rules**.

This page covers how to receive the messages in the *target* Vault and process them using **Integration Rules**.

The Vault Java SDK `QueueService`, `RecordService`, `Integration`, `IntegrationRuleService`, `HttpService`, and `QueryService` interfaces are used to implement this functionality.

For full details on the interfaces and methods used, please review the [Javadocs](https://repo.veevavault.com/).

For details of how to create the Spark Messages in the *source* Vault, see [Integration Rules Source Messages](./Integration-Rules-Source-Messages).

## Code Logic

Once the [vSdkSendWarrantyUserAction](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/actions/vSdkSendWarrantyUserAction.java) action adds a `Message` to the outbound queue, Spark sends the `Message` to the target Vault's inbound queue where it is processed by a `MessageProcessor` Vault Java SDK class.

The `MessageProcessor` then processes the messages by retrieving the integration rules, making an `HttpService` callout to the source Vault to query for more information, transforming the field data, and then creating a record in the target Vault.

In this example, [vSDKIntRuleMessageProcessor](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/processors/vSDKIntRuleMessageProcessor.java) contains the `intRulesETLWarrantiesMessage` method to process the inbound queue messages.

### Key Concepts - Target Vault

* There are 4 classes: the record action, the processor class, and two User Defined Classes (UDC):
   * The [vSdkSendWarrantyUserAction](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/actions/vSdkSendWarrantyUserAction.java) - the source Vault record action that sends the `Message`. See [Integration Rules Source Messages](./Integration-Rules-Source-Messages).
   * The [vSDKIntRuleMessageProcessor](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/processors/vSDKIntRuleMessageProcessor.java) - processes `Message` records received in the inbound queue - `vsdk_warranty_in_queue__c`.
   * The [vSDKSparkHelper](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/udc/vSDKSparkHelper.java) provides helper methods shared across the source and target Vault code, including processing objects from the Integration Transaction object on the Source Vault.
   * The [vSDKIntRulesETLWarranties](https://github.com/veeva/vsdk-spark-integration-rules-sample/blob/master/src/main/java/com/veeva/vault/custom/udc/vSDKIntRulesETLWarranties.java) processes the transformation using integration rules.
* As a `Message` comes in, if an existing **Claims Warranty** record exists in the target Vault, it will be updated. Otherwise a new record will be created.
   * Run a `QueryService` query to check for unprocessed records in the **Integration Transaction** object on the source Vault.
       * The `Message` contains the source record ID.
       * Target **Claims Warranty** records have a `source_record__c` populated.
   * Run an `IntegrationRuleService` to retrieve integration rules for the connection using the `getIntegrationRules` method, which can be used to construct a [VQL](https://developer.veevavault.com/vql) query to retrieve data from the source Vault.
       * Create a map of incoming messages.
       * Check to make sure none of the objects already exist in the target Vault.
       * The source query fields are retrieved using the `getQueryFields` method.
       * Create a query from the query object/fields for the configured integration rule. For example, `warranty_int_rule_1__c`.
       * The source record IDs are added to the query.
       * Set the records field values in the target Vault using values in `fieldRuleResults`.
       * Get the resulting values for a row based on the evaluation of the rule against a JSON query response record.
       * Set any additional custom fields.
          * Manually add the source query field `period_in_months__c` from the [related object](https://developer.veevavault.com/vql/#introduction-to-vault-relationship-queries) `warranty_period__cr`.
   * Run an `HttpService` callout from target to source Vault to query for more data using the query constructed from the `IntegrationRuleService`:
       * Evaluate the query response to return the field rule results for the integration rules.
           * For each field rule response, update **target** fields using the value from the `getTargetField` method.
       * Also update any custom fields in the **target** record:
           * Using the field `period_in_months__c` from the [related object] sub-query, combined with the `start_date__c`, calculate and update the target* record's `end_date__c`.
           * Update the target record's `integration_status__c` to `processing_successful__c`.
       * A query response of `WARNING` (not just `SUCCESS`) is also treated as a valid, data-bearing result - Vault returns `WARNING` rather than `SUCCESS` for a query whose shape triggers an advisory, such as this query's outbound subquery on `warranty_period__cr`. Only `FAILURE`/`EXCEPTION`, zero matching records, or a non-JSON response are treated as a failure, in which case a `UserException` message is raised and the record is not saved in an incomplete state.

#### Message Processor and Inbound Queue

The messages received from the queue have to be identified and processed according to custom logic. In this sample project, the `MessageProcessor` switches on the message's `integration_point` attribute, and only processes it when that attribute is `receive_warranty__c`.

When it matches, the message is pushed into a custom `intRulesETLWarrantiesMessage` method that processes the data and performs custom logic that is specific to a new `vsdk_warranty__c` message.

```java
@MessageProcessorInfo()
public class vSDKIntRuleMessageProcessor implements MessageProcessor {

    public void execute(MessageContext context) {

        Message incomingMessage = context.getMessage();

        // These message attributes are set in the user action
        // "vSdkSendWarrantyUserAction" in the source Vault
        String integrationPointApiName =
                incomingMessage.getAttribute("integration_point",
                                             MessageAttributeValueType.STRING);

        switch(integrationPointApiName) {
            case "receive_warranty__c":
                // Here we want to process the messages associated with the inbound
                // Integration Point "Receive Warranty". This is done in the method
                // "intRulesETLWarrantiesMessage"
                intRulesETLWarrantiesMessage(incomingMessage, context);
                break;
                // Add further case statements here if you wish to handle further
                // integration points
        }
    }
```

#### Processing the Message Items

Once the code has entered into the `intRulesETLWarrantiesMessage` method, the message items are parsed through and then the source record IDs are used to find existing **Claims Warranty** records in the target Vault.

The code uses the `vSDKSparkHelper.getUnprocessedObjects()` method to get all unprocessed items from the source Vault **Integration Transaction** object using a query against the records in that object. The query uses the **Status** field in the **Integration Transaction** records to get all `pending__c` records.

* If records are found, add them to the incoming message list that is used to update the target based on the integration rules.


```java
    public static void intRulesETLWarrantiesMessage(Message message,
                                                    MessageContext context) {

        List<String> incomingMessageList = VaultCollections.newList();
        String sourceVaultId = context.getRemoteVaultId();
        String integrationPointApiName =
                message.getAttribute("integration_point", MessageAttributeValueType.STRING);

        String connectionName = "vsdk_connection_to_warranties";
        String sourceObject = "vsdk_warranty__c";

        // Retrieve all items in the Message and put them in a List.
        for (String sourceRecordId : message.getMessageItems()) {
            incomingMessageList.add(sourceRecordId);
        }

        // Check for items which haven't been migrated
        // This uses a callback to the source Vault for the object
        // then add them to the incoming message list for processing
        List<String> unprocessedList = vSDKSparkHelper.getUnprocessedObjects(
                connectionName,
                sourceObject,
                integrationPointApiName,
                true);
        incomingMessageList.addAll(unprocessedList);

        vSDKIntRulesETLWarranties.process(
                incomingMessageList,
                sourceVaultId,
                sourceObject,
                connectionName,
                integrationPointApiName);
    }
```
#### Extract and Transform Records

Now that the `etlMessageMap` has been created and populated, we can initiate the process of extracting data from the source Vault and using the integration rules to transform the data into a **Claims Warranty** object record. This record will later be saved to the target Vault. The map contains the source record IDs as keys with the target record as the values.

```java

    public static void process(List<String> incomingMessageList,
                               String sourceVaultId,
                               String sourceObject,
                               String connectionName,
                               String integrationPointApiName) {
	...
        if (etlMessageMap.size() > 0) {

            v2vIntRulesETLWarrantiesFromMessageMap(etlMessageMap,
                    connectionName,
                    sourceObject,
                    destinationObject,
                    integrationApiName,
                    integrationPointApiName);
        }

	...
}
```

First we need to instantiate the Integration Rules Service. We then use the instantiated Integration Rules Service to get all Integration Rules for the Connection. See the [newGetIntegrationRulesRequestBuilder Java Doc](https://repo.veevavault.com/javadoc/vault-sdk-api/19.3.2/docs/api/com/veeva/vault/sdk/api/integration/GetIntegrationRulesRequestBuilder.html) for additional options.

```java
    private static void v2vIntRulesETLWarrantiesFromMessageMap(Map<String, Record> recordsToETL,
                                                               String connectionName,
                                                               String sourceObject,
                                                               String destinationObject,
                                                               String integrationApiName,
                                                               String integrationPointApiName) {
        ...

        // Instantiate the Integration Rule Service
        IntegrationRuleService integrationRuleService
                = ServiceLocator.locate(IntegrationRuleService.class);

        // Get integration rules for this connection
        GetIntegrationRulesRequest getIntegrationRulesRequest
                = integrationRuleService.newGetIntegrationRulesRequestBuilder()
                .withConnectionName(connectionName).build();
        GetIntegrationRulesResponse getIntegrationRulesResponse
                = integrationRuleService.getIntegrationRules(getIntegrationRulesRequest);
	...
}
```

##### Iterate through each Integration Rule

Next, we need to iterate through each integration rule and get some details from the Warranty record on the Source Vault.  We will loop through these until the desired `IntegrationRule` object `warranty_int_rule_1__c` is found. This is the integration rule that was created via MDL during setup.

Using the integration rules a [VQL query](https://developer.veevavault.com/vql/#introduction-to-vault-queries) will be dynamically created to return the source data. First the source object is retrieved from the integration rule, using the `getFieldRules().iterator().next().getQueryObject()`, which is used in the VQL `FROM` clause. Since all the field rules in this example contain the same source object, only one object is retrieved.

Next a collection of source fields is then populated using the `getQueryFields()` method, which are used to create a VQL `SELECT` clause.

In this example source data from another related relationship object `warranty_period__cr` is also mapped. As there isn't a way to configure this via integration rules, this is manually added the the VQL `SELECT` clause.

Finally a VQL `WHERE` clause  is added to bring back just the required source records. The record IDs are supplied as a single pre-quoted String HTTP token, since the `TokenRequest`'s own List tokens resolve to a bare comma list rather than a single-quoted one, and so can't drive an `IN`-list on their own.

The end VQL query is in the form of:

`SELECT name__v, customer_name__c, cover_start_date__c, extended_cover__c, manufacturer__c, (SELECT name__v, period_in_months__c FROM warranty_period__cr) FROM vsdk_warranty__c WHERE id CONTAINS (${Custom.etl_record_ids})`

```java
    private static void v2vIntRulesETLWarrantiesFromMessageMap(Map<String, Record> recordsToETL,
                                                               String connectionName,
                                                               String sourceObject,
                                                               String destinationObject,
                                                               String integrationApiName,
                                                               String integrationPointApiName) {
        ...

        for (Iterator<IntegrationRule> intRulesiterator = intRules.iterator();
             intRulesiterator.hasNext();) {
            IntegrationRule intRuleResult = intRulesiterator.next();
            String intRulePointName = intRuleResult.getIntegrationPoint();

            // Process the rule if the rule exists with a status of active.
            if (intRulePointName.equals(integrationPointApiName)) {

                intRuleExists = true;
                String queryObject
                        = intRuleResult.getFieldRules().iterator().next().getQueryObject();
                Collection<String> queryFields = intRuleResult.getQueryFields(queryObject);

                // Create a query from the query object/fields for the configured
                // Integration Rule, i.e. "warranty_int_rule_1__c".
                QueryService queryService = ServiceLocator.locate(QueryService.class);
                TokenService tokenService = ServiceLocator.locate(TokenService.class);
                TokenRequest tokenRequest = tokenService.newTokenRequestBuilder()
                        .withValue("Custom.etl_record_ids", "'" + String.join("','", recordsToETL.keySet()) + "'")
                        .build();

                List<String> selectFields = VaultCollections.newList();
                selectFields.addAll(queryFields);
                // Manually add any custom fields not included in the integration rules
                selectFields.add("(SELECT name__v, period_in_months__c FROM warranty_period__cr)");
                Query query = queryService.newQueryBuilder()
                        .withSelect(selectFields)
                        .withFrom(queryObject)
                        .withWhere("id CONTAINS (${Custom.etl_record_ids})")
                        .build();
        ...
```

The value retrieved from the query will be used later to calculate values before storing them in a **Claims Warranty** record on the target Vault.


##### Query Data from Source

Now a VQL query has been built from the integration rules, an `HttpRequest` is now setup and ready to be sent to the source Vault using a `FormHttpRequest` built via the `HttpService`'s `HttpRequestBuilder`. With the `/api/{version}/query` endpoint, we want to receive JSON data back so you send the request with the `HttpResponseBodyValueType.JSONDATA` parameter value. The `${Custom.etl_record_ids}` token in the query string is resolved server-side by passing the same `TokenRequest` into the request builder and setting `withResolveTokens(true)`.

When the `HttpRequest` response from the source Vault is received, it can be parsed through using the `JsonService` class.

```java
    private static void v2vIntRulesETLWarrantiesFromMessageMap(Map<String, Record> recordsToETL,
                                                               String connectionName,
                                                               String sourceObject,
                                                               String destinationObject,
                                                               String integrationApiName,
                                                               String integrationPointApiName) {
	...
            //This is a vault to vault Http Request to the connection i.e. `vsdk_connection_to_warranties`
            //The configured connection provides the full DNS name.
            //For the path, you only need to append the API endpoint after the DNS.
            //The query endpoint takes a POST where the BODY is the query itself.
            HttpService httpService = ServiceLocator.locate(HttpService.class);
            FormHttpRequest request = httpService.newHttpRequestBuilder()
                    .withConnectionName(connectionName)
                    .withMethod(HttpMethod.POST)
                    .withPath("/api/v24.2/query")
                    .withHeader("Content-Type", "application/x-www-form-urlencoded")
                    .withHeader("X-VaultAPI-DescribeQuery", "true")
                    .withBodyParam("q", query.getQueryString())
                    .withTokenRequest(tokenRequest)
                    .withResolveTokens(true)
                    .build();
	...
}
```

##### Map via Integration Rules

The response values are used to update the fields in the **Claims Warranty** record in the target Vault via using the integration rules.

* First, the response is parsed into a `JsonData` object.
* From the response, the `getJsonObject()` will get the response as a parseable `JsonObject`.
    * Here the `getValue` method can be used to retrieve `responseStatus`, `responseDetails`, and `data`.
* A `responseStatus` of `SUCCESS` **or `WARNING`** is treated as a data-bearing response - Vault returns `WARNING` instead of `SUCCESS` whenever the query shape triggers an advisory (such as this query's outbound subquery on `warranty_period__cr`), and `data` is still fully populated in that case. Any other `responseStatus`, a response with zero rows, a non-JSON response body, or an `HttpOperationError` from `onError` are all treated as failures: each raises a `UserException` message per affected record (via `vSDKSparkHelper.createUserExceptionMessage`) and clears those records out of `recordsToETL` so an incomplete record is never saved.
* The `data` element is an array of JSON data. This is parsed into a `JsonArray` object.
    * Each queried record is returned as an element of the array and must be parsed into a `JsonObject`.
    * `evaluateFieldRules()` then creates a collection of evaluated `FieldRuleResults` from the queried records.
    * Individual target fields can then be set from the evaluated `FieldRuleResults`.
* Target fields can also be manually populated without the use of integration rules.
    * The `warranty_period__cr` subquery is returned in the query data as a `JsonObject` from which the `period_in_months__c` can be retrieved.
    * The target records `end_date__c` field is set to the by adding the `period_in_months__c` minus a day to the `start_date__c`.
    * The target records `integration_status__c` field is set to `processing_successful__c`.

```java
private static void v2vIntRulesETLWarrantiesFromMessageMap(Map<String, Record> recordsToETL,
                                                               String connectionName,
                                                               String sourceObject,
                                                               String destinationObject,
                                                               String integrationApiName,
                                                               String integrationPointApiName) {
	...
        httpService.sendRequest(request, HttpResponseBodyValueType.JSONDATA)
                .onSuccess(httpResponse -> {

                    JsonData response = httpResponse.getResponseBody();

                    if (response.isValidJson()) {
                        String responseStatus = response.getJsonObject().getValue("responseStatus", JsonValueType.STRING);

                        if (responseStatus.equals("SUCCESS") || responseStatus.equals("WARNING")) {
                            logService.info("HTTP Query Request: {}", responseStatus);

                            JsonArray data = response.getJsonObject().getValue("data", JsonValueType.ARRAY);
                            JsonObject queryDescribe = response.getJsonObject().getValue("queryDescribe",
                                                                                         JsonValueType.OBJECT);

                            if (data.getSize() == 0) {
                                logService.info("HTTP Query Request returned 0 records for ids: {}",
                                        String.join(",", recordsToETL.keySet()));
                                for (String key : recordsToETL.keySet()) {
                                    vSDKSparkHelper.createUserExceptionMessage(
                                            integrationApiName,
                                            integrationPointApiName,
                                            "Callback query returned no matching records",
                                            "vSDKIntRulesETLWarranties",
                                            key);
                                    failedIdList.add(key);
                                }
                                recordsToETL.clear();
                            }

                            //Retrieve each record returned from the VQL query.
                            //Each element of the returned `data` JsonArray is a record with it's queried fields.
                            for (int i = 0; i < data.getSize();i++) {
                                Boolean fieldRuleErrorOccurred = false;

                                JsonObject queryRecord = data.getValue(i, JsonValueType.OBJECT);
                                String sourceId = queryRecord.getValue("id", JsonValueType.STRING);

                                // Get the resulting values for a row based on the evaluation of the rule
                                // against a json query response record
                                logService.info("Evaluate field rules request for rule: {}", intRuleResult.getName());
                                EvaluateFieldRulesRequest evaluateFieldRulesRequest
                                    = integrationRuleService.newEvaluateFieldRulesRequestBuilder()
                                      .withIntegrationRule(intRuleResult)
                                      .withTargetName(destinationObject)
                                      .withQueryDescribe(queryDescribe)
                                      .withQueryData(queryRecord)
                                      .build();
                                EvaluateFieldRulesResponse evaluateFieldRulesResponse
                                    = integrationRuleService.evaluateFieldRules(evaluateFieldRulesRequest);
                                Collection<FieldRuleResult> fieldRuleResults
                                    = evaluateFieldRulesResponse.getFieldRuleResults();

                                // Set the records field values in the target Vault using values in "fieldRuleResults"
                                for (Iterator<FieldRuleResult> fieldRuleResultIterator
                                     = fieldRuleResults.iterator(); fieldRuleResultIterator.hasNext(); ) {
                                    FieldRuleResult fieldRuleResult = fieldRuleResultIterator.next();
                                    if (!fieldRuleResult.hasError()) {
                                        recordsToETL.get(sourceId).setValue(
                                        fieldRuleResult.getTargetField(), fieldRuleResult.getValue());
                                    } else {
                                        FieldRuleError error = fieldRuleResult.getError();

                                        vSDKSparkHelper.createUserExceptionMessage(
                                            integrationApiName,
                                            integrationPointApiName,
                                            error.getMessage(),
                                            "vSDKIntRulesETLWarranties",
                                            sourceId);

                                        // Do handling based on error type and message
                                        ItemErrorType errorType = error.getType();
                                        String errorMessage = error.getMessage();
                                        logService.info("Record field error type: {}, message: {}",
                                                            errorType, errorMessage);

                                        // Remove the failed record so it's not processed until the field
                                        // error is resolved
                                        recordsToETL.remove(sourceId);

                                        // Log the failed to update records
                                                    failedIdList.add(sourceId);
                                                    fieldRuleErrorOccurred = true;
                                                    break;
                                    }
                                }

                                if (!fieldRuleErrorOccurred) {

                                    //
                                    // Set any additional custom fields
                                    //

                                    // If desired query results can be used to calculate custom fields.
                                    // For instance the period_in_months__c field within the warranty_period__cr subquery
                                    // can be retrieved via a JsonObject then JsonArray.
                                    // This is basically an embedded JSON response.

                                    JsonObject subquery = queryRecord.getValue("warranty_period__cr",
                                                                               JsonValueType.OBJECT);
                                    JsonArray subqueryData = subquery.getValue("data", JsonValueType.ARRAY);
                                    JsonObject subqueryRecord = subqueryData.getValue(0, JsonValueType.OBJECT);
                                    Integer warrantyPeriodMonths = Integer.parseInt(subqueryRecord.getValue(
                                                        "period_in_months__c", JsonValueType.STRING));

                                    // Now calculate the end_date__c by adding the warranty period minus a
                                    // day to the start_date__c
                                    LocalDate startDate = recordsToETL.get(sourceId).getValue(
                                                "start_date__c", ValueType.DATE);
                                    recordsToETL.get(sourceId).setValue("end_date__c",
                                                startDate.plusMonths(warrantyPeriodMonths).minusDays(1));

                                    // List values can also be populated, such as the integration status in
                                    // this example.
                                    recordsToETL.get(sourceId).setValue("integration_status__c",
                                            VaultCollections.asList("processing_successful__c"));

                                    // Log the successfully updated records
                                    successfulIdList.add(sourceId);
                                }
                            }

                            data = null;
                        }
                        else {
                            logService.info("HTTP Query Request: FAILURE, responseStatus: {}", responseStatus);
                            for (String key : recordsToETL.keySet()) {
                                vSDKSparkHelper.createUserExceptionMessage(
                                        integrationApiName,
                                        integrationPointApiName,
                                        "Callback query failed with responseStatus: " + responseStatus,
                                        "vSDKIntRulesETLWarranties",
                                        key);
                                failedIdList.add(key);
                            }
                            recordsToETL.clear();
                        }
                        response = null;
                    }
                    else {
                        logService.info("HTTP Query Request: FAILURE, non-JSON response body");
                        for (String key : recordsToETL.keySet()) {
                            vSDKSparkHelper.createUserExceptionMessage(
                                    integrationApiName,
                                    integrationPointApiName,
                                    "Callback query returned a non-JSON response",
                                    "vSDKIntRulesETLWarranties",
                                    key);
                            failedIdList.add(key);
                        }
                        recordsToETL.clear();
                    }
               })
              .onError(httpOperationError -> {
                  logService.info("HTTP Query Request: ERROR, message: {}", httpOperationError.getMessage());
                  for (String key : recordsToETL.keySet()) {
                      vSDKSparkHelper.createUserExceptionMessage(
                              integrationApiName,
                              integrationPointApiName,
                              httpOperationError.getMessage(),
                              "vSDKIntRulesETLWarranties",
                              key);
                      failedIdList.add(key);
                  }
                  recordsToETL.clear();
              }).execute();
	...
}
```
##### Save the transformed records using `batchSaveRecords`

We then need to save the transformed records. In this case, to deal with potential volume we use the `batchSaveRecords` method from the `RecordService`, via a `RecordBatchSaveRequest` built from the `RecordService`'s own request builder.

First, we add all of the `recordsToETL` values to the newly created `transformedRecordList`.

Next we build a `RecordBatchSaveRequest` from the `transformedRecordList` and run `batchSaveRecords`, handling any errors. In this case we are using the `UserExceptions` Spark component to surface the errors to an administrative (non-technical) users. The `UserExceptions` are implemented as object records, so the `RecordService` is used to create the `UserException` records.

```java

            List<Record> transformedRecordList = VaultCollections.newList();
            if (recordsToETL.size() > 0) {
                transformedRecordList.addAll(recordsToETL.values());
                recordsToETL.clear();

                RecordBatchSaveRequest recordBatchSaveRequest = recordService.newRecordBatchSaveRequestBuilder()
                                        .withRecords(transformedRecordList)
                                        .build();

                recordService.batchSaveRecords(recordBatchSaveRequest)
                        .onSuccesses(successMessage -> {
                            List<Record> successfulRecords = VaultCollections.newList();
                            successMessage.stream().forEach(positionalRecordId -> {
                                Record record = recordService.newRecordWithId(destinationObject,
                                        positionalRecordId.getRecordId());
                                successfulRecords.add(record);
                            });
                        })
                        .onErrors(batchOperationErrors -> {
                            batchOperationErrors.stream().forEach(error -> {
                                String errMsg = error.getError().getMessage();
                                int errPosition = error.getInputPosition();
                                String sourceId = transformedRecordList.get(errPosition).getValue("source_record__c", ValueType.STRING);

                                // Create a User Exception per record error, as each one may be different
                                //
                                // An example of when this error might occur would be if a mandatory field in the
                                // target object wasn't populated.
                                StringBuilder logMessage = new StringBuilder();
                                logMessage.append("Unable to create '").append(transformedRecordList.get(errPosition).getObjectName())
                                        .append("' record, because of '").append(errMsg).append("'.");

                                vSDKSparkHelper.createUserExceptionMessage(
                                        integrationApiName,
                                        integrationPointApiName,
                                        logMessage.toString(),
                                        "vSDKIntRulesETLWarranties",
                                        sourceId);

                                // Move the failed record from the successful to failed list
                                successfulIdList.remove(sourceId);
                                failedIdList.add(sourceId);
                            });
                        })
                        .execute();
            }

```

##### Final Cleanup

Lastly, we need to set the processed objects to `processed_c` status on the source Vault.

```java

private static void v2vIntRulesETLWarrantiesFromMessageMap(Map<String, Record> recordsToETL,
                                                               String connectionName,
                                                               String sourceObject,
                                                               String destinationObject,
                                                               String integrationApiName,
                                                               String integrationPointApiName) {
	...
        // Update the source system to say whether records have updated successfully or not,
        // by making a callback to the source Vault and updating the integration transaction
        // record associated with the source record.
        vSDKSparkHelper.setIntTransProcessedStatuses(
                successfulIdList,
                connectionName, // i.e. vsdk_connection_to_warranties
                queryObject, // i.e. vsdk_warranty__c
                integrationPointApiName,
                true);

        vSDKSparkHelper.setIntTransProcessedStatuses(
                failedIdList,
                connectionName, // i.e. vsdk_connection_to_warranties
                queryObject, // i.e. vsdk_warranty__c
                integrationPointApiName,
                false);
	...
}
```