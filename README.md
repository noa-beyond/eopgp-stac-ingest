# NOA/Beyond EOPGP STAC Ingest processor
STAC creation service, as a module for eopgp.
Ingests geospatial data and creates STAC Items according to the STAC 1.0.0 and 1.1.0 Specifications
https://github.com/radiantearth/stac-spec

---

## Initial steps

Please make sure that for the service functionality, you have a working pgSTAC instance and a valid s3 Catalog STAC path (e.g. https://s3.waw4-1.cloudferro.com/stac/).
**Service will try to read `catalog.json`** from CREODIAS_S3_BUCKET_STAC env var, and ingest STAC Items looking for the respective Collection as a child of that Catalog.

This processor initially creates a STAC json for every Item and then populates the pgSTAC instance if available.
In order to do so, the Items are related to a parent Collection which in it's turn is also a child of a Catalog.

Regarding the pgSTAC db, the processor will try to retrieve connection credentials from these environmental variables:

```
STACDB_ADMIN_USERNAME
STACDB_ADMIN_PASSWORD
STACDB_URI (ip:port)
STACDB_DBNAME
```

## How to use as a service, consuming/producing from/to kafka, and ingesting to pgSTAC

- Build docker image
- Please note that while this service generally works for ingesting Sentinel 1,2 and 3 SAFE (or SEN3) directories, this version only implements the ChDM Beyond product ingestion
- Please use **config_service_s3.json** (or mount your own) for s3 Catalog and Item location.
- Processor needs the following env vars (aside from STAC_DB creds as noted before):
CREODIAS_S3_ACCESS_KEY=***
CREODIAS_S3_SECRET_KEY=***
CREODIAS_REGION=WAW4-1
CREODIAS_ENDPOINT=https://s3.waw4-1.cloudferro.com
CREODIAS_S3_BUCKET_PRODUCT_OUTPUT=noa
CREODIAS_S3_BUCKET_STAC=stac

Execute:

```
docker run -it \
-v ./config/config_service_s3.json:/app/config/config_service_s3.json \
noastacingest noa-stac-ingest-service -db config/config_service_s3.json
```

Also mind any port forwarding needed for kafka or pgSTAC.
Please remember to use `-db` flag in order for pgSTAC to be populated (production mode)
 
## Input

The service awaits for messages which contain `"orderId", "noaId", "noaS3Path"` (please check messages definition under messaging folder). The first two are implementation specific, whereas the third, it the s3 path where the product to be ingested resides.