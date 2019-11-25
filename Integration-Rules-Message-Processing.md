In the Integration Rules scenario, Vault Spark allows developers to use the Vault Java SDK to send and receive messages from one vault (the source) to another (the target), whilst transforming the message on route using *integration rules*. 

This page covers how to receive the messages in the *target* vault and process then using *integration rules*.

The Vault Java SDK `QueueService`, `RecordService` and `IntegrationRuleService` interfaces are used to implement this functionality.

For full details on the interfaces and methods used, please review the [Javadocs](https://repo.veevavault.com/).

Details of how to create the Spark Messages in the *source* vault are covered in the page [Integration Rules Source Messages](/veevavaultdevsupport/vsdk-spark-integration-rules-sample/wikis/integration-rules-source-messages).

## Code Logic

Once the [vSDKSendWarrantyUserAction](/veeva/vsdk-spark-integration-rules-sample/blob/master/javasdk/src/main/java/com/veeva/vault/custom/actions/vSdkSendWarrantyUserAction.java) action adds a `Message` to the outbound queue, Spark sends the `Message` to the target vault's inbound queue where it is processed by a `MessageProcessor` Vault Java SDK class. 

The `MessageProcessor` then processes the messages by retrieving the integration rules, making an `HttpService` callouts to the source vault to query for more information, transforming the field data and then creating a record in the target vault.

In this example, [vSDKIntRuleMessageProcessor](/veeva/vsdk-spark-integration-rules-sample/blob/master/javasdk/src/main/java/com/veeva/vault/custom/processors/vSDKIntRuleMessageProcessor.java) contains the `intRulesETLWarrantiesMessage` method to process the inbound queue messages.

### Key Concepts - Target Vault

* The [vSDKIntRuleMessageProcessor](/veeva/vsdk-spark-integration-rules-sample/blob/master/javasdk/src/main/java/com/veeva/vault/custom/processors/vSDKIntRuleMessageProcessor.java) - processes `Message` records received in the inbound queue - `vsdk_warranty_in_queue__c`.
* As a `Message` comes in, if an existing _Claims Warranty_ record exists in the target vault it will be updated, otherwise a new record will be created.
   * Run a `QueryService` query to check for existing records in the target vault.
       * The `Message` contains the source record ID
       * Target _Claims Warranty_ records have a `source_record__c` populated
   * Run an `IntegrationRuleService` to retrieve integration rules for the `warranty_int_rule_1__c` rule, which can be used to construct a [VQL](https://developer.veevavault.com/vql) query to retrieve data from the source vault.
       * The source query fields are retrieve using the `getQueryFields` method
       * Manually add the source query field `period_in_months__c` from the [related object](https://developer.veevavault.com/vql/#introduction-to-vault-relationship-queries) `warranty_period__cr`
       * The source object is retrieve using the `getQueryObject` method for the first rule
       * The source record IDs are added to the query
   * Run an `HttpService` callout from target to source vault to query for more data using the query constructed from the `IntegrationRuleService`
       * Evaluate the query response to return the field rule results for the Integration Rules
           * For each field rule response, update **target** fields using the value from the `getTargetField` method
       * Also update any custom fields in the **target** record
           * Using the field `period_in_months__c` from the [related object] sub-query, combined with the `start_date__c`, calculate and update the **target** record's `end_date__c`
           * Update the **target** record's `integration_status__c` to `successfully_processed__c`
* Only non-empty `Message` records are processed.


#### Message Processor and Inbound Queue

The messages received from the queue have to be identified and processed according to custom logic. In this sample project, we only want to process messages that are not empty and have an `object` attribute that equals `vsdk_warranty__c`.

If they have these attributes, the message is pushed into a custom `intRulesETLWarrantiesMessage` method that processes the data and performs custom logic that is specific to a new `vsdk_warranty__c` message.

```java
@MessageProcessorInfo()
public class vSDKIntRuleMessageProcessor implements MessageProcessor {
	
    public void execute(MessageContext context) {
    	
        //Processes a message from the queue
        //Here we want to grab non-empty messages and make sure that the message has a `vsdk_warranty__c` attribute.
        //Once a record is found, an HTTP callback is made to the source vault to grab data from the source record.
        //This queried information is added to the target record.
        //After it is updated, an API record update to sent to the source vault to update the `integration_status__c`:
        //     `successfully_processed__c` - if the query and update are successful
        //     `processing_failed__c`       - if the query or update are unsuccessful
        Message message = context.getMessage();
        if (!message.getMessageItems().isEmpty() &&
            message.getAttribute("object", MessageAttributeValueType.STRING).toString().contains("vsdk_warranty__c")) {
                intRulesETLWarrantiesMessage(message, context);
        }
    }
    ...
}
```

#### Processing the Message Items

Once the code has entered into the `intRulesETLWarrantiesMessage` method, the message items are parsed through and then the source record IDs are used to find existing _Claims Warranty_ records in the target vault.

Since the _Claims Warranty_ records have a `source_record__c` field that points to a record ID in the source vault, incoming `Message` items from the source vault can be used to query against these records. This is because the incoming message has items that are set equal to the source vault's record ID.

* If records are found, add them to a etlMessageMap `Map<String, Record>` that is used to update the target based on the integration rules.
* If records are not found, add them to a etlMessageMap `Map<String, Record>`, but this time set the `source_record__c` field record ID in the source vault, so it can be identified if it's updated again in the future.


```java
public static void intRulesETLWarrantiesMessage(Message message, MessageContext context) {

...
    //Retrieve all items in the Message and put them in a Map.
    //The map is used to determine if the code wasn't able to find existing records.
    for (String sourceRecordId : message.getMessageItems()) {
        incomingMessageMap.put(sourceRecordId, "true");
        logService.info("Incoming message item: " + sourceRecordId);
    }

    //Query to see any incoming IDs match to any existing vsdk_claims_warranty__c records.
    String query = "select id, source_record__c from " + destinationObject
                  + " where source_record__c contains ('" + String.join("','", incomingMessageMap.keySet())  + "')";
    QueryResponse queryResponse = queryService.query(query);

    logService.info("Query: " + query);

    queryResponse.streamResults().forEach(qr -> {
        String id = qr.getValue("id", ValueType.STRING);
        String source_id = qr.getValue("source_record__c", ValueType.STRING);
        logService.info("Found existing record with ID: " + id);

        // Add the existing record to be extracted, transformed and loaded
        Record recordUpdate = recordService.newRecordWithId(destinationObject, id);
        etlMessageMap.put(source_id, recordUpdate);

        // Remove the record from the incoming map so it doesn't get recreated
        incomingMessageMap.remove(source_id);
    });
    queryResponse = null;

    // Add the new records to be extracted, transformed and loaded
    for (String key : incomingMessageMap.keySet()) {
        Record newSparkRecord = recordService.newRecord(destinationObject);
        newSparkRecord.setValue("source_vault__c", context.getRemoteVaultId().toString());
        etlMessageMap.put(key, newSparkRecord);
        logService.info("New incoming message item: " + key);
    }
    incomingMessageMap.clear();
    ...
}
```
#### Extract and Transform Records

Now that the `etlMessageMap` has been created and populated, we can initiate the process of extracting data from the source vault, and using the integration rules to transforming into into a _Claims Warranty_ target vault record, which will later be saved to the target vault. The map contains the source record IDs as keys with the target record as their values. 

```java

public static void intRulesETLWarrantiesMessage(Message message, MessageContext context) {
    ...
    if (etlMessageMap.size() > 0) {
        HttpCallouts.v2vIntRulesExtractAndTransformWarranties(etlMessageMap, context.getConnectionId(), destinationObject);
        transformedRecordList.addAll(etlMessageMap.values());
        etlMessageMap.clear();
    }
    ...
}
```

First, we configure the `HttpService` to make a `HttpRequest` against our configured Vault to Vault _Connection_, `vsdk_connection_to_warranties`. The API connection is authenticated via the _Authorized Connection User_ that is defined on the source vault's __Connection__ record. This will be used later to make a callback to the source vault to query for addition source data.

You do not need to provide any additional login information when connecting Vault to Vault.

```java
public static void v2vIntRulesExtractAndTransformWarranties(Map<String,Record> recordsToExtractAndTransform, String connectionId, String destinationObject) {
	
    //This is a vault to vault Http Request to the connection `vsdk_connection_to_warranties`
    HttpService httpService = ServiceLocator.locate(HttpService.class);
    HttpRequest request = httpService.newHttpRequest("vsdk_connection_to_warranties");
    ...
}
```

The `HttpRequest` object works similar to other Java based HTTP request libraries. We can set the method, path, header, and body.

For our path, we only have to append the API portion after the DNS - e.g., "/api/v19.1/query". The full DNS name is included by default when you create the request against the _Connection_ record.

##### Retrieve Integration Rules

Next we want to use `IntegrationRuleService` to retrieve details of the integration rules contained within the target vault. We will loop through these until the desired `IntegrationRule` object `warranty_int_rule_1__c` is found. This is the integration rule that was created via MDL during setup.

Using the integration rules a [VQL query](https://developer.veevavault.com/vql/#introduction-to-vault-queries) will be dynamically created to return the source data. First the source object is retrieved from the integration rule, using the `getFieldRules().iterator().next().getQueryObject()`, which is used in the VQL `FROM` clause. Since all the field rules in this example contain the same source object, only one object is retrieved.

Next a collection of source fields is then populated using the `getQueryFields()` method, which are used to create a VQL `SELECT` clause.

In this example source data from another related relationship object `warranty_period__cr` is also mapped. As there isn't a way to configure this via integration rules, this is manually added the the VQL `SELECT` clause.

Finally a VQL `WHERE` clause  is added to bring back just the required source records.

The end VQL query is in the form of:

`SELECT name__v, customer_name__c, cover_start_date__c, extended_cover__c, manufacturer__c, (SELECT name__v, period_in_months__c FROM warranty_period__cr) FROM vsdk_warranty__c where id contains CONTAINS ('source_ids')`

```java
public static void v2vIntRulesExtractAndTransformWarranties(Map<String,Record> recordsToExtractAndTransform, String connectionId, String destinationObject) {
    ...
    // Instantiate the Integration Rule Service
    IntegrationRuleService integrationRuleService = ServiceLocator.locate(IntegrationRuleService.class);

    // Create a query from the query object/fields for the configured
    // Integration Rule, i.e. "warranty_int_rule_1__c"
    //
    String query = "";
    Collection<IntegrationRule> intRules = (integrationRuleService.getIntegrationRules(connectionId));
    for (Iterator<IntegrationRule> intRulesiterator = intRules.iterator(); intRulesiterator.hasNext();) {
        IntegrationRule intRuleResult = intRulesiterator.next();
        String intRuleName = intRuleResult.getName();
        // Process the rule if the rule exists and has a status of active.
        Boolean intRuleIsActive = intRuleResult.isActive();
        if ((intRuleName.equals("warranty_int_rule_1__c")) && (intRuleIsActive)) {
            String queryObject = intRuleResult.getFieldRules().iterator().next().getQueryObject();
            Collection<String> queryFields = intRuleResult.getQueryFields(queryObject); // i.e. "vsdk_warranty__c"
            query =  "SELECT "
                    + String.join(",", queryFields)
                    + ", (SELECT name__v, period_in_months__c from warranty_period__cr)"
                    + " SELECT " + queryObject
                    + " WHERE id CONTAINS ('" + String.join("','", recordsToExtractAndTransform.keySet()) + "')";
	...
}
```

##### Query Data from Source

Now a VQL query has been built from the integration rules, an `HttpRequest` is now setup and ready to be sent to the source vault. With the `/api/{version}/query` endpoint, we want to receive JSON data back so you send the request with the `HttpResponseBodyValueType.JSONDATA` parameter value.

When the `HttpRequest` response from the source vault is received, it can be parsed through using the `JsonService` class.

```java
public static void v2vIntRulesExtractAndTransformWarranties(Map<String,Record> recordsToExtractAndTransform, String connectionId, String destinationObject) {
    ...
    //The configured connection provides the full DNS name. 
    //For the path, you only need to append the API endpoint after the DNS.
    //The query endpoint takes a POST where the BODY is the query itself.
    request.setMethod(HttpMethod.POST);
    request.appendPath("/api/v19.3/query");
    request.setHeader("Content-Type", "application/x-www-form-urlencoded");
    request.setBodyParam("q", query);
    ...
}
```

##### Map via Integration Rules

The response values are used to update the fields in the _Claims Warranty_ record in the target vault via using the integration rules.

* First, the response is parsed into a `JsonData` object
* From the response, the `getJsonObject()` will get the response as a parseable `JsonObject`
    * Here the `getValue` method can be used to retrieve `responseStatus`, `responseDetails`, and `data`
* The `data` element is an array of JSON data. This is parsed into a `JsonArray` object.
    * Each queried record is returned as an element of the array and must be parsed into a `JsonObject`. 
    * `evaluateFieldRules()` then creates a collection of evaluated `FieldRuleResults` from the queried records.
    * Individual target fields can then be set from the evaluated `FieldRuleResults`.
* Target fields can also be manually populated without the use of integration rules
    * The `warranty_period__cr` subquery is returned in the query data as a `JsonObject` from which the `period_in_months__c` can be retrieved.
    * The target records `end_date__c` field is set to the by adding the `period_in_months__c` minus a day to the `start_date__c`
    * The target records `integration_status__c` field is set to `processing_successful__c`.

```java
public static void v2vIntRulesExtractAndTransformWarranties(Map<String,Record> recordsToExtractAndTransform, String connectionId, String destinationObject) {
	...
        httpService.send(request, HttpResponseBodyValueType.JSONDATA)
                .onSuccess(httpResponse -> {

                    JsonData response = httpResponse.getResponseBody();

                    if (response.isValidJson()) {
                        String responseStatus = response.getJsonObject().getValue("responseStatus", JsonValueType.STRING);

                        if (responseStatus.equals("SUCCESS")) {

                            JsonArray data = response.getJsonObject().getValue("data", JsonValueType.ARRAY);
                            JsonObject queryDescribe = response.getJsonObject().getValue("queryDescribe", JsonValueType.OBJECT);

                            //Retrieve each record returned from the VQL query.
                            //Each element of the returned `data` JsonArray is a record with it's queried fields.
                            for (int i = 0; i < data.getSize();i++) {
                                JsonObject queryRecord = data.getValue(i, JsonValueType.OBJECT);

                                String sourceId = queryRecord.getValue("id", JsonValueType.STRING);
                                // Get the resulting values for a row based on the evaluation of the rule against a json query response record
                                Collection<FieldRuleResult> fieldRuleResults = integrationRuleService.evaluateFieldRules(intRuleResult, destinationObject, queryDescribe, queryRecord);

                                // Set the records field values in the target vault using values in "fieldRuleResults"
                                for (Iterator<FieldRuleResult> fieldRuleResultIterator = fieldRuleResults.iterator(); fieldRuleResultIterator.hasNext(); ) {
                                    FieldRuleResult fieldRuleResult = fieldRuleResultIterator.next();
                                                recordsToExtractAndTransform.get(sourceId).setValue(fieldRuleResult.getTargetField(), fieldRuleResult.getValue());
                                            }

                                    //
                                    // Set any additional custom fields
                                    //

                                    // If desired query results can be used to calculate custom fields.
                                    // For instance the period_in_months__c field within the warranty_period__cr subquery
                                    // can be retrieved via a JsonObject then JsonArray.
                                    // This is basically an embedded JSON response.
                                    JsonObject subquery = queryRecord.getValue("warranty_period__cr", JsonValueType.OBJECT);
                                    JsonArray subqueryData = subquery.getValue("data", JsonValueType.ARRAY);
                                    JsonObject subqueryRecord = subqueryData.getValue(0, JsonValueType.OBJECT);
                                    Integer warrantyPeriodMonths = Integer.parseInt(subqueryRecord.getValue("period_in_months__c", JsonValueType.STRING));

                                    // Now calculate the end_date__c by adding the warranty period minus a day to the start_date__c
                                    LocalDate startDate = recordsToExtractAndTransform.get(sourceId).getValue("start_date__c", ValueType.DATE);
                                    recordsToExtractAndTransform.get(sourceId).setValue("end_date__c", startDate.plusMonths(warrantyPeriodMonths).minusDays(1));

                                    // List values can also be populated, such as the integration status in this example.
                                    recordsToExtractAndTransform.get(sourceId).setValue("integration_status__c", VaultCollections.asList("processing_successful__c"));

                            }
                            data = null;
                        }
                        else {
                            for (String key : recordsToExtractAndTransform.keySet()) {
                                recordsToExtractAndTransform.get(key).setValue("integration_status__c", VaultCollections.asList("processing_failed__c"));
                            }
                        }
                        response = null;
                    }
                    else {
                        logService.info("v2vIntRulesExtractAndTransformWarranties error: Received a non-JSON response.");
                    }
                })
                .onError(httpOperationError -> {
                    logService.info("v2vIntRulesExtractAndTransformWarranties error: httpOperationError.");

                    for (String key : recordsToExtractAndTransform.keySet()) {
                        recordsToExtractAndTransform.get(key).setValue("integration_status__c", VaultCollections.asList("processing_failed__c"));
                    }
                }).execute();
	        ...
}
```

##### Save to Target

After `v2vIntRulesExtractAndTransformWarranties` has run and the target records are ready to be updated, the `batchSaveRecords` method is run to update the target records.

For records that failed to update, an error message is written to the logs.

```java
public static void intRulesETLWarrantiesMessage(Message message, MessageContext context) {

    ...

    // Save the records to the target vault
    if (transformedRecordList.size() > 0) {
        recordService.batchSaveRecords(transformedRecordList).onSuccesses(successMessage -> {

        List<Record> successfulRecords = VaultCollections.newList();
        successMessage.stream().forEach(positionalRecordId -> {
            Record record = recordService.newRecordWithId(destinationObject, positionalRecordId.getRecordId());

            successfulRecords.add(record);
        });

    }).onErrors(batchOperationErrors -> {
        batchOperationErrors.stream().findFirst().ifPresent(error -> {
            String errMsg = error.getError().getMessage();
            int errPosition = error.getInputPosition();
            String name = transformedRecordList.get(errPosition).getValue("name__v", ValueType.STRING);

            logService.info("intRulesETLWarrantiesMessage error: Unable to create '" + transformedRecordList.get(errPosition).getObjectName() + "' record: '" +
							name + "' because of '" + errMsg + "'.");
        });
    }).execute();

        logService.info(message.toString());
    }
}
```
