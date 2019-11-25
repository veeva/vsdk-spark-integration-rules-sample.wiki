Vault Spark is a message queue system that allows developers to use the Vault Java SDK to send and receive messages from a durable queue. It can be used to allow for loosely coupled, asynchronous integration within a vault, between different vaults, or between vault and an external system. This example use case focuses on using Spark Integration Rules to transform data from a source vault's data model to a target vault's data and describes an example use cases along with sample code that you can use with your vault to step through the code in the Vault Java SDK Debugger.

## **Introduction**

The **vsdk-spark-integration-rules-sample** project covers the use of Spark Messaging to propagate messages from one vault (source) to another vault (target) using integration rules to map and transform values between the differing data models on route. The project will step through:

* Setup of the necessary Vault to Vault components
    * Vault _Connection_ records
    * Vault _Queues_ for the inbound and outbound Spark Messages
    * Vault MDL for the Integration Rules
    * Various Vault components for the sample project
    * Vault Reference Lookups
* Sample Code for:
    * Message with integration rules and an HTTP Callback - a user action on the _Warranties_ record in the source vault sends a message from a source vault to a target vault. This initiates a message processor in the target vault which retrieves the Integration Rules, before HTTP Callout in the target vault using the Vault API to query for more information the source vault, before transforming the data using the integration rules and creating or updating a _Claims Warranties_ record in the target vault.

**You will need two sandbox vaults to run through this project.**


### Business Use Cases

#### Data Sync

A user needs to sync data from a **Warranty** record in one source vault to a **Claims Warranty** record in another target vault. The data sync should be synced manually by the user by running the user action **Send Warranty**.

The user needs to be able to tell if a data sync is successful from the source and target vault through the use of a _Integration Status_ field.

## **Setup**

There are five main steps to setup this project for use.
1.  Create _Connection_ records in the source and target vaults that link them together.
2.  Import the _vault packages_ to create necessary components. 
3.  Create the Spark Message _Queues_.
4.  Load the _MDL_ integration rules.
5.  Create the vault _Reference Lookups_.

The project contains separate vault packages (VPK) in the "deploy-vpk" directory with the necessary Objects and Vault Java SDK code. One is for your *source* vault - the vault where you want to send messages from - and the second one is for your *target* vault - the vault where you want the messages to be delivered.

### **Create Connections**

The *Connection* object is used to create records that define connections between different vaults or between a vault and an external system.

In this use case, we will create Vault to Vault records to link a *source* vault to a *target* vault.

#### First, in the source vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
2.  Choose the **Vault to Vault** connection type. Select **Continue**.
3.  Enter **Connection to Warranties** in the **Name** field. 
4.  Enter **vsdk_connection_to_warranties** in the **API Name** field. 
5.  Enter your target vault's ID in the **Remote Vault Id** field. 
6.  Select your vault owner as the **Authorized Connection User**.
7.  Select **Save**.

    <img src="https://user-images.githubusercontent.com/50919160/69556704-226be580-0f9d-11ea-82c3-470ad966c7cd.png"  label="workflowstep1" width="75%"/>

8. From the **Actions** menu of the new connection record, select **Download Connection File**

    *  This connection file is uploaded into the target vault to authorize a connection back to the source vault.

    ![actionsMenu](https://user-images.githubusercontent.com/50919160/69557030-cfdef900-0f9d-11ea-9eeb-1f1f3d7ebf76.png)

#### Next, in the target vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
2.  Choose the **Vault to Vault** connection type. Select **Continue**.
3.  Enter **Connection to Warranties** in the **Name** field. 
4.  Enter **vsdk_connection_to_warranties** in the **API Name** field. 
5.  Select your vault owner as the **Authorized Connection User**.
6.  Select **Save**.
7. From the **Actions** menu of the new connection record, select **Connect from File**
8. At the prompt, select **Choose** and locate the connection file you downloaded from your source vault.
9. Select **Continue**.

After a successful upload of the connection file, the connections in both vaults should have a Lifecycle State of "Active" and the "Remote Vault Details" section should be populated.

The connection between vaults is now validated and ready for use!


### **Import Vault Packages**

The VPKs need to be deployed to your vault prior to debugging these use cases. 

#### First, you need to download the project

1.  Clone or download the sample Maven project [vSDK Spark Integration Rules Sample](https://github.com/veeva/vsdk-spark-integration-rules-sample) from GitHub.
2.  Run through the [Getting Started](https://developer.veevavault.com/sdk/#Getting_Started) guide to set up your deployment environment.


#### **Target Vault** - deploy the required code and components

1.  In the **target** vault, log in and navigate to **Admin > Deployment > Inbound Packages** and click **Import**.
2.  Select the following file: 

    > **Object** components and **Message Processor** code:  `<PROJECT_DIRECTORY>\deploy-vpk\target-vault\vsdk-spark-integration-rules-target-components.vpk`

3.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all components in the package.  
4.  Review the prompts to deploy the package. You will receive an email when the deployment is complete.

#### **Source vault** - deploy the required components

1.  In the **source** vault, log in and navigate to **Admin > Deployment > Inbound Packages** and click **Import**.
2.  Select the following file:  

    > **Object** components:  `<PROJECT_DIRECTORY>\deploy-vpk\source-vault\vsdk-spark-integration-rules-source-components.vpk`.

3.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all code components in the package.  
4.  Review the prompts to deploy the package. You will receive an email when the deployment is complete.
Once the packages have been deployed, you will want to review the configuration and understand the normal behavior so you can observe the effects of the sample code. Any warnings in the deployment logs can be ignored.

Below is a rundown of the included components.

##### Objects
Source Vault:
-   **Warranty** (vsdk_warranty__c)
-   **Warranty Period** (warranty_period__c)
-   **Manufacturer** (manufacturer__c)

Target Vault:
-   **Claims Warranty** (vsdk_claims_warranty__c)
-   **Product Maker** (product_maker__c)

##### Picklists

Source Vault:
-   **Send to Claims Status** (send_to_claims_status__c)

Target Vault:
-   **Integration Status** (integration_status__c)

##### Tabs
Source Vault:
-  **Warranties** (warranties__c)

Target Vault:
-  **Claims Warranties** (claims_warranties__c)

##### Code
Source Vault:
-  vSDK Record Action: com.veeva.vault.custom.actions.vSdkSendWarrantyUserAction.java

Target Vault:
-  Message Processor:    com.veeva.vault.custom.processors.vSDKIntRuleMessageProcessor.java


### **Create Queues**
A **Queue** on each of the target and source vaults needs to be configured to utilize the Spark messaging functionality. These queues will handle messages that are produced via the Vault Java SDK `Message` and `QueueService`.

#### Target Vault Queue

1.  The target vault queue needs to be configured first.
2.  In the **target** vault, log in and navigate to **Admin > Configuration > Queue Setup > Queues** and click **Create**.
3.  Set the following values:
    *  **Label**: vSDK Warranty In Queue
    *  **Name**: vsdk_warranty_in_queue
    *  **Queue Type**: Inbound
    *  **Message Processor**: com.veeva.vault.custom.processors.vSDKIntRuleMessageProcessor
    *  **Message Processor User**: your Vault Owner user.
4. Click **Save**
5. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
6. Select the **vsdk_connection_to_warranties** and click **Save**.


#### Source Vault Queue

1.  The source vault queue needs to be configured second.
2.  In the **source** vault, log in and navigate to **Admin > Configuration > Queue Setup > Queues** and click **Create**.
3.  Set the following values:
    *  **Label**: vSDK Warranty Out Queue
    *  **Name**: vsdk_warranty_out_queue
    *  **Queue Type**: Outbound
4. Click **Save**
5. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
6. Select the **vsdk_connection_to_warranties**.
7. For **Deliver to Queue**, select the **vsdk_warranty_in_queue__c**.
8.  Click **Save**.

### **Create Integration Rules**

#### **Target Vault** - deploy the integration rules using MDL

1.  Open Postman
2.  Click **Manage Environments** icon in the upper right corner of the Postman app and either add a **new** or **edit** an existing environment for your Vault.

    <img src="https://user-images.githubusercontent.com/50919160/69557179-103e7700-0f9e-11ea-9c58-d8db2c8b140e.png"  label="Postman Manage Environments Button" width="30%"/>
3.  Populate the environment variables as shown below, entering your Vault specific values in the **CURRENT VALUE** fields, then apply the changes :

    <img src="https://user-images.githubusercontent.com/50919160/69557300-42e86f80-0f9e-11ea-9e81-00f7e46dd687.png"  label="Postman Environment Settings" width="75%"/>

4.  In the dropdown menu select **File > Import...**
5.  Choose the following file: 

    > **Object** components and **Message Processor** code:  `<PROJECT_DIRECTORY>\mdl\target-vault\spark-integration-rules-create-mdl-sample.postman_collection.json`

6.  From the **Collections** menu, select the project **spark-integration-rules-create-mdl-sample** and expand the menu.  
7.  Ensure the Vault environment edited in step 3 is selected in the dropdown in the upper right corner of the Postman app.
8.  Under the project **spark-integration-rules-create-mdl-sample**, click on the action **Get Session ID - Username/Password** to select it. This operation POSTS a request to Vault to get a Session ID.
9.  Click on the **Send** button in the upper right corner, to obtain a Session ID, which automatically gets populated into an Environment Variable.
10.  Under the project **spark-integration-rules-create-mdl-sample**, click on the action **Execute MDL (RECREATE) Integration rule warranty_int_rule_1__c** to select it. 
11.  Now click **Body** to show the MDL statement used to create the Integrationrule, as shown:
     <img src="https://user-images.githubusercontent.com/50919160/69557570-bdb18a80-0f9e-11ea-86a3-d577b743b04a.png"  label="MDL Create Integration Rule" width="75%"/>
12.  Click on the **Send** button in the upper right corner, to POST the MDL request to create the integration rule.

### **Create Reference Lookups**

#### **Get Source Lookup IDs**
1.  In the **source** vault, log in and navigate to **Admin > Business Admin > Objects > Manufactures**.
2.  Click the gear icon and select **Edit Columns** and make sure "ID" is in the **Selected Columns** list before pressing **Save**.
3.  Click the gear icon and select **Export CSV**.
4.  Store the source CSV File as it will contain the **Manufacturers** object records including the **ID** fields, and will look something like the image shown, but with different IDs:

    <img src="https://user-images.githubusercontent.com/50919160/69557614-d0c45a80-0f9e-11ea-827a-0bf0f8619993.png"  label="Source Manufacturers CSV" width="30%"/>

#### **Populate Reference Lookups in the Target**

1.  In the **target** vault, log in and navigate to **Admin > Connections > Connection to Warranties**.
2.  Expand the section **Reference Lookups**.
3.  Click **Add**
4.  Set the following values:
    *  **Select Reference Lookup Type**: Object
    *  **Select Target Object**: product_makers__c
    <img src="https://user-images.githubusercontent.com/50919160/69557660-e46fc100-0f9e-11ea-9353-4ba5b713451f.png" label="Create Reference Lookup" width="35%"/>

5.  Click **Continue**
6.  Set the **Target Key Field** to **ID (id)**
7.  Click **Add**
8.  Set the following values:
    *  **Source Key**: Your ID field from the Source CSV file
    *  **Target Key**: The ID associated to the Source Product ID
    *  **Status**: Active
    <img src="https://user-images.githubusercontent.com/50919160/69557760-0bc68e00-0f9f-11ea-92e3-fe2109220598.png" label="Reference Lookup Item" width="35%"/>

9. Click **Save**
10. Repeat steps 7 to 9 for each Manufacturer / Product Maker in the csv source file, changing the **Source Key** and **Target Key** values.
    <img src="https://user-images.githubusercontent.com/50919160/69557800-197c1380-0f9f-11ea-9de1-3e6be33fde67.png" label="Connection Reference Lookups" width="75%"/>



## **Next Steps**

### Data Sync

- [Run the project](https://github.com/veeva/vsdk-spark-integration-rules-sample/wiki/Int-Rules-Run-the-Project) provides details of how to run the project.
- [Code logic](https://github.com/veeva/vsdk-spark-integration-rules-sample/wiki/Integration-Rules-Source-Messages) provides a detailed understanding of how the sample components work for data sync.
