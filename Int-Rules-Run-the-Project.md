# Run the Project

To see the project in action, follow the steps below. As part of the _Setup_, the required code has already been deployed to your vault. 

This project involves creating a record in the source vault that then creates a record in the target vault, transforming the data using the integration rules.

### Source Vault:
1.  In the **source** vault, select the **Warranty** tab and  **Create** a new record.      

    <img src="https://user-images.githubusercontent.com/50919160/69558323-ea19d680-0f9f-11ea-873d-0639d44b71c1.png"  label="step1" width="70%">

2.  Enter values in the following fields:
    *  **Customer Name** e.g. John Smith
    *  **Status** e.g. Active
    *  **Manufacturer** e.g. Raleigh
    *  **Extended Cover** e.g. Checked
    *  **Cover Start Date** e.g. Today
    *  **Warranty Period** e.g. 5 Years

    <img src="https://user-images.githubusercontent.com/50919160/69558436-1fbebf80-0fa0-11ea-982c-ab67485a0e62.png"  label="step2" width="75%">

3.  Click  **Save**.
4.  On the new *Warranty* record, click the gear symbol and select the **Send Warranty** user action.

    <img src="https://user-images.githubusercontent.com/50919160/69558487-3c5af780-0fa0-11ea-819d-ec18e6d686e2.png"  label="step4" width="80%">

The record will then be sent to the target Vault.

### Target Vault:
1.  In the **target** vault, select the **Claims Warranties** tab.
2.  Select your _Claims Warranty_ record.
3.  Notice that the fields have been populated and transformed using the migration rules
    *  **Warranty Number** - Auto populated
    *  **Warranty Holder** - _Text Field mapping_ from source **Customer Name** field
    *  **Product Maker** - _Reference lookup_ on source object **Manufacturer**
    *  **Warranty Plus Cover** - _Yes/No Field mapping_ from source **Extended Cover** field
    *  **Start Date** - _Date Field mapping_ from source **Cover Start Date** field
    *  **End Date** - Calculated in Java SDK code using source **Cover Start Date** plus the **Duration**
    *  **Duration** - _Select_ to _Text Field mapping_ from source **Warranty Period** field
    *  **Info** - _Default Text Field_ in mapping rules
    *  **Integration Status** - Hardcoded in Java SDK code
    *  **Originating Warranty** - [Link formula field](https://vaulthelp2.vod309.com/wordpress/admin-user-help/admin-basics/vault-formula-reference-guide/#other_functions) to the Source Vault record

    <img src="https://user-images.githubusercontent.com/50919160/69558533-4da40400-0fa0-11ea-8b2c-80bc7d36cdec.png"  label="step3" width="50%">

---

That completes the sample project. Please refer to the wiki pages and code for more details about the project.


