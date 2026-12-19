---
title: Set up Cognitive Services
hide_title: true
status: stable
---
# Setting up Azure AI Services and Azure OpenAI resources for SynapseML 

In order to use SynapseML's OpenAI or Azure AI Services features, specific Azure resources are required. This documentation walks you through the process of setting up these resources and acquiring the necessary credentials.

First, create an Azure subscription to create resources.
* A valid Azure subscription - [Create one for free](https://azure.microsoft.com/free/cognitive-services/).

## Azure OpenAI

The [Azure OpenAI service](https://azure.microsoft.com/products/cognitive-services/openai-service/) can be used to solve a large number of natural language tasks through chat, responses, and embedding APIs. To make it easier to scale your prompting workflows from a few examples to large datasets of examples, we have integrated the Azure OpenAI service with the distributed machine learning library SynapseML. This integration makes it easy to use the Apache Spark distributed computing framework to process millions of prompts with the OpenAI service. The legacy Completions API and SynapseML `OpenAICompletion` transformer are deprecated and retired; use chat completions or responses APIs for text generation.

To set up your Azure OpenAI Resource for SynapseML usage you need to: 
* [Apply for access to Azure OpenAI](https://aka.ms/oai/access) if you do not already have access. 
* [Create an Azure OpenAI resource](https://docs.microsoft.com/azure/cognitive-services/openai/how-to/create-resource?pivots=web-portal#create-a-resource) 
* In your Azure OpenAI resource, go to **Resource Management** > **Keys and Endpoint**. Store the key as a secret in Azure Key Vault, not in the notebook.

## Azure AI Services

To set up [Azure AI Services](https://azure.microsoft.com/en-us/products/ai-services) for use with SynapseML you first need to:
* Make sure you have permission to create Azure AI resources and accept the responsible AI terms.
* [Create Azure AI service (Decision, Language, Speech, Vision) resource](https://ms.portal.azure.com/#create/Microsoft.CognitiveServicesAllInOne). You can follow the steps at [Create a multi-service resource for Azure AI services](https://learn.microsoft.com/en-us/azure/ai-services/multi-service-resource?tabs=windows&pivots=azportal#create-a-new-azure-cognitive-services-resource). 
* In your Azure AI Services resource, go to **Resource Management** > **Keys and Endpoint**. Store the key as a secret in Azure Key Vault, not in the notebook.

## Manage secrets with Azure Key Vault and access the secrets with find_secret

Use `find_secret` to read the key at runtime. Keep the identity that creates or rotates the secret separate from the identity that reads it. Never print the secret or save it in notebook output.

### Create Azure Key Vault

Refer to [this article](https://learn.microsoft.com/azure/key-vault/general/quick-create-portal) to create a key vault using Azure Portal

### Save secret to Azure Key Vault

Have someone with permission to set secrets open **Secrets** > **+ Generate/Import**, enter a name and the resource key as the secret value, and select **Create**. The notebook does not need write access.

### Grant read access to the notebook identity

For direct reads, grant access only to the required secret or a vault dedicated to this workload. Use the vault's existing permission model:

- **Azure RBAC:** In **Access control (IAM)**, assign [Key Vault Secrets User](https://learn.microsoft.com/azure/key-vault/general/rbac-guide) to the identity that reads the secret.
- **Vault access policy:** Grant only **Get** under **Secret permissions** for a read by name. Access policies apply to the whole vault.

### Use find_secret on Microsoft Fabric / Power BI

Grant the identity running the notebook the read access described above. Pass the vault name, not its URL, as `keyvault`.

### Use find_secret on Azure Databricks

- For a Key Vault-backed secret scope, use a dedicated vault configured for **Vault access policy**. The Azure Databricks service needs **Get** and **List** on secrets. Scope readers can access all secrets in that vault.
- On Databricks, go to `https://<databricks-instance>#secrets/createScope`. This URL is case sensitive.
 

<img src="https://mmlspark.blob.core.windows.net/graphics/adb_create_secret_scope.png" width="600" />



- Enter the name of the secret scope and choose desired Manage Principal.
- Go to your Azure Key Vault -> Properties and find the **DNS Name** (Vault URI on Azure Key Vault) and **Resource ID**. Enter the DNS Name and Resource ID on Databricks createScope page.


<img src="https://mmlspark.blob.core.windows.net/graphics/adb_find_resource_id.png" width="600" />


- Select **Create**. Grant the notebook identity **READ** on the scope and pass the scope name as `keyvault`.
 

Refer to [this article](https://learn.microsoft.com/azure/databricks/security/secrets/secret-scopes#--create-an-azure-key-vault-backed-secret-scope) for more details.


### Use find_secret on Synapse

`find_secret` calls `mssparkutils.credentials.getSecret(keyvault, secret_name)` without a linked service. For an interactive notebook, grant the signed-in user read access and pass the vault name as `keyvault`.

To use the Synapse workspace managed identity instead, grant it the same read access, configure an Azure Key Vault linked service, and call `mssparkutils.credentials.getSecret(vault_name, secret_name, linked_service_name)` directly.

### Quick Test

Replace `mmlspark-build-keys` with your vault name (or Databricks scope name) and `ai-services-api-key` with the name of your Azure AI Services secret.


```python
from synapse.ml.services.language import AnalyzeText
from synapse.ml.core.platform import find_secret

ai_service_key = find_secret(
    secret_name="ai-services-api-key", keyvault="mmlspark-build-keys"
)
ai_service_location = "eastus"  # use your own AI service location

df = spark.createDataFrame(
    data=[
        ["en", "Dr. Smith has a very modern medical office, and she has great staff."],
        ["en", "I had a wonderful trip to Seattle last week."],
    ],
    schema=["language", "text"],
)

entity_recognition = (
    AnalyzeText()
    .setKind("EntityRecognition")
    .setLocation(ai_service_location)
    .setSubscriptionKey(ai_service_key)
    .setTextCol("text")
    .setOutputCol("entities")
    .setErrorCol("error")
    .setLanguageCol("language")
)

df_results = entity_recognition.transform(df)
display(df_results.select("language", "text", "entities.documents.entities"))
```

Your result should looks like

| language         | text     | entities |
|--------------|-----------|------------|
| en           | Dr. Smith has a very modern medical office, and she has great staff.      | [{"category": "Person", "confidenceScore": 0.98, "length": 5, "offset": 4, "subcategory": null, "text": "Smith"}, {"category": "Location", "confidenceScore": 0.79, "length": 14, "offset": 28, "subcategory": "Structural", "text": "medical office"}, {"category": "PersonType", "confidenceScore": 0.85, "length": 5, "offset": 62, "subcategory": null, "text": "staff"}]        |
| en           | I had a wonderful trip to Seattle last week.  | [{"category": "Event", "confidenceScore": 0.74, "length": 4, "offset": 18, "subcategory": null, "text": "trip"}, {"category": "Location", "confidenceScore": 1, "length": 7, "offset": 26, "subcategory": "GPE", "text": "Seattle"}, {"category": "DateTime", "confidenceScore": 0.8, "length": 9, "offset": 34, "subcategory": "DateRange", "text": "last week"}]       |
