# Run the Project

To see the project in action, follow the steps below. As part of the _Setup_, the required code has already been deployed to your vault. 

This project involves creating a record in the source vault that then creates a record in the target vault, changing the data using the integration rules.

### Source Vault:
1.  In the **source** vault, select the **Warranty** tab and  **Create** a new record.      

    <img src="uploads/bff2e32c6668f67da5f58ea317a71633/Veeva_Vault_Create_Warranty.png"  label="step1" width="70%">

2.  Enter values in the following fields:
    *  **Customer Name** e.g. John Smith
    *  **Status** e.g. Active
    *  **Manufacturer** e.g. Raleigh
    *  **Extended Cover** e.g. Checked
    *  **Cover Start Date** e.g. Today
    *  **Warranty Period** e.g. 5 Years

    <img src="uploads/daea9a376480a3469440782bd6dd199f/2019_09_23_11_47_21_Veeva_Vault_Add_Warranty_Details.png"  label="step2" width="75%">

3.  Click  **Save**.
4.  On the new *Warranty* record, click the gear symbol and select the **Send Warranty** user action.

    <img src="uploads/2081f516a20b2ab60e954a4a166eccfc/Veeva_Vault_Send_Warranties.png"  label="step4" width="80%">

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

    <img src="uploads/4e2546c4c94b1666f04cf3d74d2b44ac/Target_Claims_Warranties.png"  label="step3" width="50%">

---

That completes the sample project. Please refer to the wiki pages and code for more details about the project.


