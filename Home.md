Vault Spark is a message queue system that allows developers to use the Vault Java SDK to send and receive messages from a durable queue. It can be used to allow for loosely coupled, asynchronous integration within a vault, between different vaults, or between vault and an external system. This example use case focuses on using Spark Integration Rules to transform data from a source vault's data model to a target vault's data and describes an example use cases along with sample code that you can use with your vault to step through the code in the Vault Java SDK Debugger.

## **Introduction**

The **vsdk-spark-integration-rules-sample** project covers the use of Spark Messaging to propagate messages from one vault (source) to another vault (target) using integration rules to map and transform values between the differing data models on route. The project will step through:

* Setup of the necessary Vault to Vault components
    * Vault _Connection_ records
    * Vault _Queues_ for the inbound and outbound Spark Messages
    * Vault Connection _Integrations_ to organize an integration business process
    * Vault Integration _Integration Points_ to organize full round-trip step in an integration
    * Vault MDL for the Integration Rules
    * Various Vault components for the sample project
    * Vault Reference Lookups
* Sample Code for:
    * Message with integration rules and an HTTP Callback - a user action on the _Warranties_ record in the source vault sends a message from a source vault to a target vault. This initiates a message processor in the target vault which retrieves the Integration Rules, before HTTP Callout in the target vault using the Vault API to query for more information the source vault, before transforming the data using the integration rules and creating or updating a _Claims Warranties_ record in the target vault.

**You will need two sandbox vaults to run through this project.**

### Business Use Case

#### Connected Data

A user needs to share data from a **Warranty** record in one source vault to a **Claims Warranty** record in another target vault. The data sharing should be started manually by the user by running the user action **Send Warranty**.

The user needs to be able to tell if a data share is successful from the source and target vault through the use of a _Integration Status_ field.

## **Setup**

There are seven main steps to setup this project for use.
1.  Create and configure _Connection_ records in the source and target vaults that link them together.
1.  Import the _Vault Packages (VPKs)_ to create necessary components. 
1.  Create and configure the Spark Message _Queues_.
1.  Create and configure Integrations
1.  Create and configure Integration Points
1.  Load the _MDL_ integration rules.
1.  Create and configure the vault _Reference Lookups_.

The project contains separate vault packages (VPK) in the "deploy-vpk" directory with the necessary Objects and Vault Java SDK code. One is for your *source* vault - the vault where you want to send messages from - and the second one is for your *target* vault - the vault where you want the messages to be delivered.

### **Create Connections**

The *Connection* object is used to create records that define connections between different vaults or between a vault and an external system.

In this use case, we will create Vault to Vault records to link a *source* vault to a *target* vault.

#### First, in the source vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
1.  Choose the **Vault to Vault** connection type. Select **Continue**.
1.  Enter **Connection to Warranties** in the **Name** field. 
1.  Enter **vsdk_connection_to_warranties** in the **API Name** field. 
1.  Select your vault owner as the **Authorized Connection User**.
1.  Select **Save**.

    <img src="https://user-images.githubusercontent.com/60440990/77177573-fbbd4780-6a82-11ea-86d3-d1123caa49bb.png"  label="workflowstep1" width="90%"/>

8. From the **Actions** menu of the new connection record, select **Download Connection File**

    *  This connection file is uploaded into the target vault to authorize a connection back to the source vault.

    <img src="https://user-images.githubusercontent.com/60440990/77177851-72f2db80-6a83-11ea-98cc-4ec40162cb12.png"  label="Download Connection File" width="25%"/>

#### Next, in the target vault

1.  Log in and navigate to **Admin** > **Connections** tab > **Connections** and click **Create**
1.  Choose the **Vault to Vault** connection type. Select **Continue**.
1.  Enter **Connection to Warranties** in the **Name** field. 
1.  Enter **vsdk_connection_to_warranties** in the **API Name** field. 
1.  Select your vault owner as the **Authorized Connection User**.
1.  Click **Save**.
1. From the **Actions** menu of the new connection record, select **Connect from File**
1. At the prompt, select **Choose** and locate the connection file you downloaded from your source vault.
1. Click **Continue**.

#### Last, Approve the Connections

To Activate the Connection between your two Vaults you must Approve the Connection on both Vaults.

1. Log into your Source Vault
1. Navigate to **Admin** > **Connections**
1. Click on your newly created Connection (It should be called _Connection to Warranties_
1. At the top in green is a prompt (see screen shot), click on the **Complete** button
1. In popup select the **Approve Connection** radio button, and click the **Complete** button
1. Repeat steps 1 through 5 on your Target Vault

<img src="https://user-images.githubusercontent.com/60440990/77177949-9d449900-6a83-11ea-9275-44bc5e2cb1cf.png"  label="Approve Connection" />

<img src="https://user-images.githubusercontent.com/60440990/77178000-b2b9c300-6a83-11ea-9b67-b380ca70327a.png"  label="Approve Connection" width="45%"/>

After a successful upload of the connection file, the connections in both vaults should have a Lifecycle State of "Active" and the "Remote Vault Details" section should be populated.

The connection between vaults is now validated and ready for use!

### **Import Vault Packages**

The VPKs need to be deployed to your vault prior to debugging these use cases. 

#### First, you need to download the project

1. Clone or download the sample Maven project [vSDK Spark Integration Rules Sample](https://github.com/veeva/vsdk-spark-integration-rules-sample) from GitHub.
1. Run through the [Getting Started](https://developer.veevavault.com/sdk/#Getting_Started) guide to set up your deployment environment.

#### **Source vault** - deploy the required components

1. Navigate to **Admin** > **Settings**
1. Click the **Edit** button in the upper right
1. In the **Configuration Management section**, ensure that the **Allow Inbound Packages** checkbox is checked
1. Then navigate to **Admin** > **Deployment** > **Inbound Packages** and click **Import**.
1. Select the following file:  

    > **Object** components:  `<PROJECT_DIRECTORY>\deploy-vpk\source-vault\vsdk-spark-integration-rules-source-components-1.vpk`.

6.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all code components in the package.  
7.  Review the prompts and then click **Next** then **Finish** to deploy the package. You will receive an email when the deployment is complete. Any warnings in the deployment logs can be ignored.
8. Then in **Admin** > **Deployment** > **Inbound Packages**, again and click **Import**.
9. Select the following file:  

    > **Object** components:  `<PROJECT_DIRECTORY>\deploy-vpk\source-vault\vsdk-spark-integration-rules-source-components-2.vpk`.

10.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all code components in the package.  
11.  Review the prompts and then click **Next** then **Finish** to deploy the package. You will receive an email when the deployment is complete.
Once the packages have been deployed, you will want to review the configuration and understand the normal behavior so you can observe the effects of the sample code. Any warnings in the deployment logs can be ignored.
#### **Target Vault** - deploy the required code and components

1. Navigate to **Admin** > **Settings**
1. Click the **Edit** button in the upper right
1. In the *Configuration Management section**, ensure that the **Allow Inbound Packages** checkbox is checked
1. Navigate to **Admin** > **Deployment** > **Inbound Packages** and click **Import**.
1. Select the following file: 

    > **Object** components and **Message Processor** code:  `<PROJECT_DIRECTORY>\deploy-vpk\target-vault\vsdk-spark-integration-rules-target-components.vpk`

3.  From the **Actions** menu, select **Review & Deploy**. Vault displays a list of all components in the package.  
4.  Review the prompts to deploy the package. You will receive an email when the deployment is complete.

Below is a rundown of the included components.

##### Objects
Source Vault:
- **Warranty** (vsdk_warranty__c)
- **Warranty Period** (warranty_period__c)
- **Manufacturer** (manufacturer__c)
- **Integration Transaction** (integration_transaction__c)

Target Vault:
- **Claims Warranty** (vsdk_claims_warranty__c)
- **Product Maker** (product_maker__c)

##### Object Actions
Source Vault:
- **Send Warranty** (vsdk_warranty__c.send_warranty__c)

##### Picklists

Source Vault:
- **Send to Claims Status** (send_to_claims_status__c)
- **Transaction Status** (transaction_status__c)

Target Vault:
- **Integration Status** (integration_status__c)

##### Tabs
Source Vault:
- **Warranties** (warranties__c)

Target Vault:
- **Claims Warranties** (claims_warranties__c)

##### Page Layouts
Source Vault:
- **Integration Transaction Detail Page Layout** (integration_transaction_detail_page_layo__c)
- **Warranty Period Detail Page Layout** (warranty_period_detail_page_layout__c)
- **Manufacturer Detail Page Layout** (manufacturer_detail_page_layout__c)
- **Warranty Detail Page Layout** (warranty_detail_page_layout__c)

Target Vault:
- **Product Maker Detail Page Layout** (product_maker_detail_page_layout__c)
- **Claims Warranty Detail Page Layout** (claims_warranty_detail_page_layout__c)

##### Code
Source Vault:
- Record Action: com.veeva.vault.custom.actions.vSdkSendWarrantyUserAction.java

Target Vault:
- Message Processor:  com.veeva.vault.custom.processors.vSDKIntRuleMessageProcessor.java
- User Defined Class: com.veeva.vault.custom.udc.vSDKIntRulesETLWarranties
- User Defined Class: com.veeva.vault.custom.udc.vSDKIntRulesHelper

### **Create Queues**
A **Queue** on each of the target and source vaults needs to be configured to utilize the Spark messaging functionality. These queues will handle messages that are produced via the Vault Java SDK `Message` and `QueueService`.

<img src="https://user-images.githubusercontent.com/60440990/77178334-2e1b7480-6a84-11ea-8cab-4930237cc7a3.png"  label="Queue Config"/>

#### Target Vault Queue

1.  The target vault queue needs to be configured first.
2.  In the **target** vault, log in and navigate to **Admin** > **Configuration** > ***Queue Setup** > **Queues** and click **Create**.
3.  Set the following values:
    *  **Label**: vSDK Warranty In Queue
    *  **Name**: vsdk_warranty_in_queue
    *  **Queue Type**: Inbound
    *  **Message Processor**: com.veeva.vault.custom.processors.vSDKIntRuleMessageProcessor
    *  **Message Processor User**: &lt;Vault Owner&gt;
4. Click **Save**
5. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
6. Select the **vsdk_connection_to_warranties** and click **Save**.

#### Source Vault Queue

1.  The source vault queue needs to be configured second.
1.  In the **source** vault, log in and navigate to **Admin** > **Configuration** > **Queue Setup** > **Queues** and click **Create**.
1.  Set the following values:
    *  **Label**: vSDK Warranty Out Queue
    *  **Name**: vsdk_warranty_out_queue
    *  **Queue Type**: Outbound
1. Click **Save**
1. On the new Queue, scroll down to the **Queue Connections** section and click **Create**.
1. Select the **vsdk_connection_to_warranties**.
1. For **Deliver to Queue**, select the **vsdk_warranty_in_queue__c**.
1.  Click **Save**.

### **Create Integration**

Integrations are a way to organize the business process supported by the Spark integration.  It gives non-coders insight into the configuration and goals of an integrations. It is recommended to use descriptive naming that indicates to a non-technical viewer what an integration is used for.

#### **Source Vault** - Create the 'Warranties' integration

1. Navigate to **Admin** > **Connections**
1. Select the **Connection** you created earlier called 'Connection to Warranties'
1. Expand the **Integrations section** and click the **Create** button.
1. Set the following values
   * **Name**: Warranties
   * **Integration API Name**: warranties__c
   * **Status**: Active
1. Click **Save**

<img src="https://user-images.githubusercontent.com/60440990/77178456-54d9ab00-6a84-11ea-8815-51d636b457de.png"  label="Integration Configuration"/>

#### **Target Vault** - Create the Warranties integration

1. Navigate to **Admin** > **Connections**
1. Select the **Connection** you created earlier called 'Connection to Warranties'
1. Expand the **Integrations section** and click the **Create** button.
1. Set the following values
   * **Name**: Warranties
   * **Integration API Name**: warranties__c
   * **Status**: Active
1. Click **Save**

### **Create Integration Points**

Integration points are a way to organize a complete round trip of data flows.  There are multiple Integration Points for each Integration.  This gives a non-coder user insight into some of the details of an Integration.

#### **Source Vault** - Create the outbound Integration Point

1. Navigate to **Admin** > **Connections**
1. Select the **Connection** you created earlier called 'Connection to Warranties'
1. Expand the **Integration section** and click on the 'Warranties' **Integration** you just created
1. Expand the **Integration Points - Inbound** and **Integration Point - Outbound** sections
   * **Note**: There is no Inbound Integration Point configured on the Source system.  In this demo data only flows outbound from the source system with no inbound messages.  One way integration.
1. Click the **Create** button in the **Integration Points - Outbound** section.
1. Set the following values
   * **Name**: Send Warranty
   * **Integration Point API Name**: send_warranty_c
   * **Description**: Send Warranty Record
   * **Status**: Active
1. Click **Save**

<img src="https://user-images.githubusercontent.com/50919160/77524448-440fa780-6e7f-11ea-8bb4-72ca8feb45e8.png"  label="Integration Point Configuration" width="90%"/>

#### **Target Vault**

For the Target Vault we will setup Inbound and Outbound Connections to support the full round trip required to share data and update the Source Vault.

##### Configure Outbound

1. Navigate to **Admin** > **Connections**
1. Select the **Connection** you created earlier on the source system.
1. Expand the **Integration section** and click on the “Warranties” **Integration** you just created
1. Expand the **Integration Points - Inbound** and **Integration Point - Outbound** sections.
1. Click the **Create** button in the **Integration Points - Outbound** section.
1. Set the following values
   * **Name**: Sample Outbound
   * **Integration Point API Name**: sample_outbound
   * **Description**: Sample Outbound
   * **Status**: Active
1. Click **Save**

##### Configure Inbound

1. Navigate to **Admin** > **Connections**
1. Select the **Connection** you created earlier on the source system.
1. Expand the **Integration section** and click on the “Warranties” **Integration** you just created
1. Expand the **Integration Points - Inbound** and **Integration Point - Outbound** sections.
1. Click the **Create** button in the **Integration Points - Inbound** section.
1. Set the following values
   * **Name**: Receive Warranty
   * **Integration Point API Name**: receive_warranty__c
   * **Description**: Receive Warranty Record
   * **Status**: Active
1. Click **Save**

### **Create Integration Rules**

#### **Target Vault** - deploy the integration rules using MDL

1. Navigate to **Admin** > **Connections**
2. Select **Integration Rules** in the **Integration Config** section and click on the **+ Create** button
3. Set the following values
   * **Label**: Warranties
   * **Name**: warranty_int_rule_1__c
   * **Status**: Active
   * **Connection**: vsdk_connection_to_warranties
   * **Integration Point**: receive_warranty__c
4. Click **Save**
5. In the **Field Rules** section, click on the **+ Create** button
6. Set the following values
   * **Target Object**: Claims Warranties
   * **Target Object Field**: Source Record (source_record__c)
   * **Label**: Source Record
   * **Name**: warranty_field_rule_1__c
   * **Query Object**: Warranties
   * **Query Object Field**: ID (id)
   * **Status**: Active
7. Click **Save** and press **warranty_int_rule_1__c** in the breadcrumb trail
8. Repeat steps 5 to 7 for each of the following **Field Rules**:

| Target Object | Target Object Field | Label | Name | Query Object | Query Object Field | Default | Reference Lookup Type | Reference Lookup |
| ------ | ------ | ------ | ------ | ------ | ------ | ------ | ------ | ------ |
| Claims Warranties | Warranty Holder | Warranty Holder | warranty_field_rule_2__c | Warranties | Customer Name | | | |
| Claims Warranties | Start Date | Start Date | warranty_field_rule_3__c | Warranties | Cover Start Date | | | |
| Claims Warranties | Info | Info | warranty_field_rule_4__c | | | Created by Vault to Vault integration | | |
| Claims Warranties | Product Maker | Product Maker | warranty_field_rule_5__c | Warranties | Manufacturer | | Object | product_maker__c |
| Claims Warranties | Warranty Plus Cover | Warranty Plus Cover | warranty_field_rule_6__c | Warranties | Extended Cover | | | |
| Claims Warranties | Duration | Duration | warranty_field_rule_7__c | Warranty Periods | Name | | | |


<img src="uploads/36e7caab2494a2fa5119c284323f8507/2020-10-01_11_55_14-Window_Integration_Field_Rules.png" />


## **Next Steps**

### Data Sync

- [Run the project](/Int-Rules-Run-the-Project) provides details of how to run the project.
- [Code logic](/Integration-Rules-Source-Messages) provides a detailed understanding of how the sample components work for data sync.

### **Create Reference Lookups**

#### **Get Source Lookup IDs**
1.  In the **source** vault, log in and navigate to **Admin > Business Admin > Objects > Manufactures**.
2.  Click the gear icon and select **Edit Columns** and make sure "ID" is in the **Selected Columns** list before pressing **Save**.
3.  Click the gear icon and select **Export CSV**.
4.  Store the source CSV File as it will contain the **Manufacturers** object records including the **ID** fields, and will look something like the image shown, but with different IDs:

    <img src="https://user-images.githubusercontent.com/60440990/77179241-70918100-6a85-11ea-9dc8-2937fabed9fd.png"  label="Source Manufacturers CSV" width="30%"/>

#### **Populate Reference Lookups in the Target**

1.  In the **target** vault, log in and navigate to **Admin > Connections > Connection to Warranties**.
2.  Expand the section **Reference Lookups**.
3.  Click **Add**
4.  Set the following values:
    *  **Select Reference Lookup Type**: Object
    *  **Select Target Object**: product_makers__c
    <img src="https://user-images.githubusercontent.com/60440990/77179314-8b63f580-6a85-11ea-9dec-37dee82c65cf.png" label="Create Reference Lookup" width="35%"/>

5.  Click **Continue**
6.  Set the **Target Key Field** to **ID (id)**
7.  Click **Add**
8.  Set the following values:
    *  **Source Key**: Your ID field from the Source CSV file
    *  **Target Key**: The ID associated to the Source Product ID
    *  **Status**: Active
    <img src="https://user-images.githubusercontent.com/60440990/77179367-a20a4c80-6a85-11ea-94eb-d4d310483597.png" label="Reference Lookup Item" width="35%"/>

9. Click **Save**
10. Repeat steps 7 to 9 for each Manufacturer / Product Maker in the csv source file, changing the **Source Key** and **Target Key** values.
    <img src="https://user-images.githubusercontent.com/60440990/77179437-ba7a6700-6a85-11ea-98fb-cc84d3c40b60.png" label="Connection Reference Lookups" width="75%"/>

## **Next Steps**

### Data Sync

- [Run the project](Int-Rules-Run-the-Project) provides details of how to run the project.
- [Code logic](Integration-Rules-Source-Messages) provides a detailed understanding of how the sample components work for data sync.