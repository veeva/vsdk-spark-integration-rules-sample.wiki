In the Integration Rules scenario, Vault Spark allows developers to use the Vault Java SDK to send and receive messages from one vault (the source) to another (the target), whilst transforming the message on route using *integration rules*. 

This page covers how to create and input Spark Messages into a Vault Queue for the *source* vault. The Vault Java SDK `QueueService` and `Message` interfaces are used to implement this functionality. 

Receiving the messages in the *target* vault and processing integration rules is covered in the page [Spark Integration Rules Message Processing](/veevavaultdevsupport/vsdk-spark-integration-rules-sample/wikis/Int-Rules-Messaging-Processing). 

For full details on the interfaces and methods used, please review the [Javadocs](https://repo.veevavault.com/).

## Code Logic

When the record action `Send Warranty` is called for a new or existing `Warranty` object records, the [vSDKSendWarrantyUserAction](/veeva/vsdk-spark-integration-rules-sample/blob/master/javasdk/src/main/java/com/veeva/vault/custom/actions/vSdkSendWarrantyUserAction.java) action uses a Vault to Vault messaging queue. It parses through record action calls to create a `Message` object with details from the record. 

It also adds the event `Vault Session Id` to the `Message` which can be used by the target vault to understand the content of where `Message` has come from. This `Message` is then added to an outbound vault queue via the `QueueService`.

### Key Concepts - Source Vault

* Parse through all the `vsdk_warranty__c` object records against which the `Send Warranty` user action has been called, adding their ID values as items to the `Message`.
* Add the `Message` to the outbound queue - `vsdk_warranty_out_queue__c`.
* The `send_to_claims_pending__c` field on both the source vault objects is used to track the status/progress of the integration.

#### Parsing the Incoming Data

First, we need to prepare the Spark Messages based on the incoming data. In our example, we only handle the record action `Send Warranty` for _Warranty_ records. This is indicated in the `@RecordActionInfo` command where the `object` and `label` are specified.

As with the trigger example we only extract the ID to ensure the message is lightweight - each message item can only be a length 100 and you can only have 500 items per message - we have to extract the record `ID` from the insert and limit each message. The IDs are added to a Map in batches of 500 for efficiency and then passed to the `moveMessagesToQueue` method. 

This method contains logic to process the IDs into the queue: 

```java 
@RecordActionInfo(label="Send Warranty", object="vsdk_warranty__c")
public class vSdkSendWarrantyUserAction implements RecordAction {
    // This action is available for configuration in Vault Admin.
    public boolean isExecutable(RecordActionContext context) {
        return true;
    }
    public void execute(RecordActionContext recordActionContext) {

        LogService logService = ServiceLocator.locate(LogService.class);

        List vaultIds = VaultCollections.newList();
        String event = "Send Warranty";

        for (Record actionRecord : recordActionContext.getRecords()) {

            if (vaultIds.size() < 500) {
                vaultIds.add(actionRecord.getValue("id", ValueType.STRING));
            } else {
                moveMessagesToQueue( "vsdk_warranty_out_queue__c",
                        "vsdk_warranty__c",
                        event,
                        vaultIds);
                vaultIds.clear();
            }
        }

        if (vaultIds.size() > 0){
            moveMessagesToQueue( "vsdk_warranty_out_queue__c",
                    "vsdk_warranty__c",
                    event,
                    vaultIds);
        }

    }

    ...

}
```

##### Spark Messages and the Outbound Queue

Once in the `moveMessagesToQueue` method, the Spark Message is constructed and put into the queue. 

The Queue parameter is passed into the method to dictate where Spark Messages will be delivered to, which relate to the Queue and Connection records configured in the _Setup_ section dictate where Spark Messages will be delivered to. The outbound `vsdk_warranty_out_queue__c` queue is configured to use the `vsdk_connection_to_warranties` that is connected to your target vault.

When a `Message` is added to the `vsdk_warranty_out_queue__c`, they will be forwarded to the queue connections that are defined on the queue; therefore, the messages will be delivered to the target vault's inbound queue.

The below code shows how to initialize a `Message` and `QueueService` object against the `vsdk_warranty_out_queue__c` outbound queue. The attributes are used in the target vault `MessageProcessor` to determine how to handle the message.

```java 
    // Move to the Spark Queue AFTER the record has successfully been inserted.
    public void moveMessagesToQueue(String queueName, String objectName, String recordEvent, List vaultIds) {

        QueueService queueService = ServiceLocator.locate(QueueService.class);
        LogService logService = ServiceLocator.locate(LogService.class);
        RecordService recordService = ServiceLocator.locate(RecordService.class);
        List<Record> recordList = VaultCollections.newList();
        Message message = queueService.newMessage(queueName)
                .setAttribute("object", objectName)
                .setAttribute("event", recordEvent)
                .setMessageItems(vaultIds);
        PutMessageResponse response = queueService.putMessage(message);
        ...
    }

```

##### Post-processing of the Incoming Data

After the message is added to the outbound queue `vsdk_warranty_out_queue__c`, the sample code checks to see if it was successful or not.

*  On failure, the code will update the incoming record with an `send_to_claims_status__c` value of `send_to_claims_failed__c`.
*  On success, the code will and update the record with an `send_to_claims_status__c` value of `send_to_claims_pending__c`.

Should a subsequent error occurs when saving the record change, an 'OPERATION_NOT_ALLOWED' error will be raise to the user through the Vault UI.

```java 
        ...

        //Check that the message queue successfully processed the message.
        //If it's successful, change the `send_to_claims_status__c` flag to 'send_to_claims_pending__c'.
        //If there is an error, change the `send_to_claims_status__c` flag to 'send_to_claims_failed__c'.
        if (response.getError() != null) {
            logService.info("ERROR Queuing Failed: " + response.getError().getMessage());

            for (Object vaultId : vaultIds) {
                Record recordUpdate = recordService.newRecordWithId(objectName, vaultId.toString());
                recordUpdate.setValue("send_to_claims_status__c", VaultCollections.asList("send_to_claims_failed__c"));
                recordList.add(recordUpdate);
            }
        }
        else {
            for (Object vaultId : vaultIds) {
                Record recordUpdate = recordService.newRecordWithId(objectName, vaultId.toString());
                recordUpdate.setValue("send_to_claims_status__c", VaultCollections.asList("send_to_claims_pending__c"));
                recordList.add(recordUpdate);
            }
        }

        //If a subsequent error occurs save the record change, raise an 'OPERATION_NOT_ALLOWED'
        //error through the Vault UI.
        if (recordList.size() > 0) {
            recordService.batchSaveRecords(recordList)
                    .onErrors(batchOperationErrors -> {

                        //Iterate over the caught errors.
                        //The BatchOperation.onErrors() returns a list of BatchOperationErrors.
                        //The list can then be traversed to retrieve a single BatchOperationError and
                        //then extract an **ErrorResult** with BatchOperationError.getError().
                        batchOperationErrors.stream().findFirst().ifPresent(error -> {
                            String errMsg = error.getError().getMessage();
                            int errPosition = error.getInputPosition();
                            String name = recordList.get(errPosition).getValue("name__v", ValueType.STRING);
                            throw new RollbackException("OPERATION_NOT_ALLOWED", "Unable to create '" +
                                    recordList.get(errPosition).getObjectName() + "' record: '" +
                                    name + "' because of '" + errMsg + "'.");
                        });
                    })
                    .execute();
        }

        ...

```

The Spark Message is now en route from the _source_ vault's outbound queue to the _target_ vault's inbound queue.

## **Next Steps**

* [Spark Integration Rules Message Processing](https://github.com/veeva/vsdk-spark-integration-rules-sample/wiki/Integration-Rules-Message-Processing) provides a detailed understanding of how Integration Rules are handled in the _target_ vault.


