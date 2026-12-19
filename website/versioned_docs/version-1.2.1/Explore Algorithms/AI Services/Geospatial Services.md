---
title: Geospatial Services
hide_title: true
status: stable
---
<img width="500"  src="https://azurecomcdn.azureedge.net/cvt-18f087887a905ed3ae5310bee894aa53fc03cfffadc5dc9902bfe3469d832fec/less/images/section/azure-maps.png" />

# Azure Maps Geospatial Services

Use [Azure Maps](https://azure.microsoft.com/services/azure-maps/) Search to convert addresses to coordinates and coordinates to addresses. Neither example requires Azure Maps Creator.

> **Retirement notice:** Azure Maps Creator and the Azure Maps Spatial service retired on September 30, 2025. The point-in-polygon workflow is included for historical reference only. This retirement does not affect the Search examples below.

## Usage

### Geocode addresses
[**Address Geocoding**](https://docs.microsoft.com/rest/api/maps/search/post-search-address-batch) The Search Address Batch API sends batches of queries to Search Address API using just a single API call. This API geocodes text addresses or partial addresses and the geocoding search index will be queried for everything above the street level data. **Note** that the geocoder is very tolerant of typos and incomplete addresses. It will also handle everything from exact street addresses or street or intersections as well as higher level geographies such as city centers, counties, states etc.

### Reverse Geocode Coordinates
[**Reverse Geocoding**](https://docs.microsoft.com/rest/api/maps/search/post-search-address-reverse-batch) The Search Address Reverse Batch API sends batches of queries to Search Address Reverse API using just a single API call. This API takes in location coordinates and translates them into human readable street addresses. Most often this is needed in tracking applications where you receive a GPS feed from the device or asset and wish to know what address where the coordinate is located.

## Prerequisites

1. Sign into the [Azure Portal](https://portal.azure.com) and create an Azure Maps account by following these [instructions](https://docs.microsoft.com/azure/azure-maps/how-to-manage-account-keys#create-a-new-account).
1. [Install SynapseML on Azure Databricks](../../Get%20Started/Install%20SynapseML.md#databricks).
1. Store your [Maps account key](https://docs.microsoft.com/azure/azure-maps/how-to-manage-authentication#view-authentication-details) in a Databricks secret scope. Update `find_secret` with your secret name and scope name.
1. Run both **Shared code** cells, then run either geocoding sample.

## Shared code

To get started, we'll need to add this code to the project:


```python
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.sql.functions import col, get
from synapse.ml.stages import FixedMiniBatchTransformer, FlattenBatch
```


```python
from synapse.ml.services.geospatial import AddressGeocoder, ReverseAddressGeocoder
from synapse.ml.core.platform import find_secret

# An Azure Maps account key
maps_key = find_secret(secret_name="azuremaps-api-key", keyvault="mmlspark-build-keys")
```

## Geocoding sample

The azure maps geocoder sends batches of queries to the [Search Address API](https://docs.microsoft.com/rest/api/maps/search/getsearchaddress). The API limits the batch size to 10000 queries per request.  


```python
df = spark.createDataFrame(
    [
        ("One, Microsoft Way, Redmond",),
        ("400 Broad St, Seattle",),
        ("350 5th Ave, New York",),
        ("Pike Pl, Seattle",),
        ("Champ de Mars, 5 Avenue Anatole France, 75007 Paris",),
    ],
    [
        "address",
    ],
)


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


# Run the Azure Maps geocoder to enhance the data with location data
geocoder = (
    AddressGeocoder()
    .setSubscriptionKey(maps_key)
    .setAddressCol("address")
    .setOutputCol("output")
)

# Restore one row per address before selecting the first match.
batch = FixedMiniBatchTransformer().setBatchSize(10).transform(df)
results = FlattenBatch().transform(geocoder.transform(batch))
display(extract_location_fields(results))
```

## Reverse Geocoding sample

The azure maps reverse geocoder sends batches of queries to the [Search Address Reverse API](https://docs.microsoft.com/rest/api/maps/search/get-search-address-reverse) using just a single API call. The API allows caller to batch up to 10,000 queries per request


```python
# Create a dataframe that's tied to its column names
df = spark.createDataFrame(
    (
        (
            (48.858561, 2.294911),
            (47.639765, -122.127896),
            (47.621028, -122.348170),
            (47.734012, -122.102737),
        )
    ),
    StructType([StructField("lat", DoubleType()), StructField("lon", DoubleType())]),
)

# Run the Azure Maps geocoder to enhance the data with location data
rev_geocoder = (
    ReverseAddressGeocoder()
    .setSubscriptionKey(maps_key)
    .setLatitudeCol("lat")
    .setLongitudeCol("lon")
    .setOutputCol("output")
)

# Restore one row per coordinate pair before selecting the first match.
batch = FixedMiniBatchTransformer().setBatchSize(10).transform(df)
results = FlattenBatch().transform(rev_geocoder.transform(batch))
display(
    results.select(
        col("*"),
        get("output.response.addresses", 0)
        .getField("address")
        .getField("freeformAddress")
        .alias("Address"),
        get("output.response.addresses", 0)
        .getField("address")
        .getField("country")
        .alias("Country"),
    ).drop("output")
)
```

## Point in polygon (historical reference only)

The former workflow provisioned Azure Maps Creator, uploaded GeoJSON polygons, passed the returned data ID to `CheckPointInPolygon`, and deleted the upload afterward. Following the [service retirement](https://azure.microsoft.com/en-us/updates/v2/azure-maps-creator-services-retirement-on-30-september-2025), `CheckPointInPolygon.transform()` throws `UnsupportedOperationException`. To check containment, use a spatial library with your coordinates and polygon data instead.
