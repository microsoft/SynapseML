---
title: Quickstart - Flooding Risk
hide_title: true
status: stable
---
# Geocoding King County addresses for flood risk analysis

Use Azure Maps Search to get coordinates for a sample of King County, Washington, addresses.

> **Retirement notice:** Azure Maps Creator and the Azure Maps Spatial service retired on September 30, 2025. The flood-zone classification step is historical only. The code below still geocodes addresses but does not determine whether a property is in a flood zone.

The following data has been sourced from King County's Open data portal. [_Link_](https://data.kingcounty.gov/)
1. [Address Data](https://mmlspark.blob.core.windows.net/publicwasb/maps/KingCountyAddress.csv)
1. [Flood plains](https://mmlspark.blob.core.windows.net/publicwasb/maps/KingCountyFloodPlains.geojson)

## Prerequisites

Create an Azure Maps account and store its key in your secret store. Update `find_secret` with your secret name and vault name (or Databricks scope name). Geocoding does not require Azure Maps Creator or a polygon upload.


```python
from synapse.ml.core.platform import find_secret

# Azure Maps account key
maps_key = find_secret(secret_name="azuremaps-api-key", keyvault="mmlspark-build-keys")
```

### Load address data:


```python
data = spark.read.option("header", "true").csv(
    "wasbs://publicwasb@mmlspark.blob.core.windows.net/maps/KingCountyAddress.csv"
)

# Visualize incoming schema
print("Schema:")
data.printSchema()

# Choose a subset of the data for this example
subset_data = data.limit(50)
display(subset_data)
```

### Wire-up the Address Geocoder

We will use the address geocoder to enrich the dataset with location coordinates of the addresses.


```python
from pyspark.sql.functions import col, get
from synapse.ml.stages import FixedMiniBatchTransformer, FlattenBatch
from synapse.ml.services.geospatial import AddressGeocoder


def extract_location_fields(df):
    # Use this function to select only lat/lon columns into the dataframe
    return df.select(
        col("*"),
        get("output.response.results", 0)
        .getField("position")
        .getField("lat")
        .alias("Latitude"),
        get("output.response.results", 0)
        .getField("position")
        .getField("lon")
        .alias("Longitude"),
    ).drop("output")


# Azure Maps geocoder to enhance the dataframe with location data
geocoder = (
    AddressGeocoder()
    .setSubscriptionKey(maps_key)
    .setAddressCol("FullAddress")
    .setOutputCol("output")
)

# Set up a fixed mini batch transformer to geocode addresses
batched_dataframe = geocoder.transform(
    FixedMiniBatchTransformer().setBatchSize(10).transform(subset_data.coalesce(1))
)
geocoded_addresses = extract_location_fields(
    FlattenBatch().transform(batched_dataframe)
)

# Display the results
display(geocoded_addresses)
```

## Flood-zone classification (historical reference only)

The original workflow uploaded the floodplain GeoJSON to Azure Maps Creator, used `CheckPointInPolygon` to test each address against the polygons, and deleted the upload. Following the [service retirement](https://azure.microsoft.com/en-us/updates/v2/azure-maps-creator-services-retirement-on-30-september-2025), `CheckPointInPolygon.transform()` throws `UnsupportedOperationException`.

For a new analysis, use a spatial library to compare the geocoded points with the floodplain polygons. Treat addresses with missing coordinates as unknown, not outside the flood zone.
