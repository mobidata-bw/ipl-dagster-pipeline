# Changelog

The changelog lists most feature changes between each release.

## [unreleased]
- 

## 2026-12-21
- change: bump dagster to v1.13.35 and dagster-docker to v0.29.35, and other dependency updates
- ⚠️roadworks database table asset: The roadworks asset now includes long term and short term Autobahn roadworks. The source is stated in property `reference` and is either `roadworks_svzbw` (formerly stated as `MobiData BW`, `roadworks_adb_long_term` and `roadworks_adb_long_term`). roadworks now have a new property `schedule`, which provides a recurring schedule which in OMS opening hours notation. It lists the time windows per weekday on which this roadwork is active.
- fix: `datex2-xml2json` has been upgraded to [0.0.6](https://github.com/datex2-tools/datex2-xml2json/blob/9493c048fe17c6ee1400ef3bae8bae5c8441cee2/CHANGELOG.md#006), which fixes an issue with missing `originalLaneNumber` values and adds `exceptionPeriods`
- ⚠️ Change to Python 3.14 as the base python version (3.14 is the maximum python release dagster 1.13.35 supports)
- ⚠️ Use GDAL in same version as locally installed

## 2026-12-18

- ⚠️ adapt to [schema-based GTFS import using `postgis-gtfs-importer` v8](https://github.com/mobidata-bw/ipl-orchestration/blob/2188f5351995e3b14e099f740210c52bc2b6934a/CHANGELOG.md#gtfs-import-changes)

## 2026-12-07

- ⚠️ change: bump [datex2-xml2json](https://pypi.org/project/datex2-xml2json/) to `0.0.5`. Note: GeoJSON and GeoParquet's property `routeCommendation` has been replaced by `routeCommendations` which is now an array of strings, and a couple of `overallSituation` properties have been added (see the [changelog](https://github.com/datex2-tools/datex2-xml2json/blob/b43d0f785cb4f8f8d60f77a99a67860f6c854859/CHANGELOG.md#005) for details).
- change: bump dagster to v1.13.32 and dagster-docker to v0.29.32.

## 2026-11-10
- ⚠️ Addition: New public asset `traffic/roadworks/roadworks_and_events_bw.parquet`, which, for now, bundles situation records of the three situation publications [roadworks_adb_short_term](https://mobilithek.info/offers/641235133820284928), [roadworks_adb_long_term](https://mobilithek.info/offers/641228542228467712) and [roadworks_svzbw](https://mobilithek.info/offers/-5342395678156131804). The conversion/merging logic is provided via [datex2-xml2json](https://pypi.org/project/datex2-xml2json/). This requires a new ENV VAR:
  - `GEOPARQUET_TEMP_DIR`: the directory into which temporary parquet files are generated before they are aggregated to `traffic/roadworks/roadworks_and_events_bw.parquet`
- change: bump dagster to v1.13.29 and dagster-docker to v0.29.29.

## 2026-09-08
- New database table `vg25_gem` (borders of German municipalities) municpalitiesimported from `Verwaltungsgrenzen` geopackage, and new materialized views `sharing_stations_with_ars` and `vehicles_with_ars`, which have add the "Amtlicher Regionalschlüssel" (ARS) by (left) joining against the `vg25_gem` table .

## 2026-08-10
- New publication: from new URL `$REROUTING_MANAGEMENT_SVZBW_DATEX2_DOWNLOAD_URL` a rerouting publication is downloaded and written to `$WWW_ROOT/traffic/rerouting_management/rerouting_management_svzbw.datex2.xml`

## 2026-06-29
- Fix: in case of a download error, let the task fail instead of storing the exception response as download result

## 2026-05-18
- ⚠️ Addition: download roadworks/incidents datasets from Mobilithek and republish them (traffic/roadworks/roadworks_adb_short_term.datex2.xml, traffic/roadworks/roadworks_adb_long_term.datex2.xml, traffic/incidents/incidents_lmsbw.datex2.xml ). This requires new ENV VARs:
  `$IPL_MOBILITHEK_CERT_PATH`, `$IPL_MOBILITHEK_KEY_PATH` as paths to Mobilithek download certificates, as well as subscription URLs for the following *Autobahn GmbH des Bundes (ADB)* and * Landesmeldestelle Baden-Württemberg (LMSBW))* datasets:
  - `IPL_ROADWORKS_ADB_SHORT_TERM_DATEX2_DOWNLOAD_URL`: https://mobilithek.info/offers/641235133820284928 
  - `IPL_ROADWORKS_ADB_LONG_TERM_DATEX2_DOWNLOAD_URL`: https://mobilithek.info/offers/641228542228467712
  - `IPL_INCIDENTS_LMSBW_DATEX2_DOWNLOAD_URL` : https://mobilithek.info/offers/857127500689977344

## 2026-05-08
- Fix: Fix broken geojson geometries introduced with 2026-05-04

## 2026-05-05
- Fix: Provide unique IDs for multi-period roadworks.
- ⚠️ BEMaS roadwork IDs, which were uuids copied straight from BEMaS situation records, now have a three digit counter appended (e.g. ".001") to guarantee that they are still unique after situation records with multiple validtyPeriods are split in multiple incidents.

## 2026-05-04

- Fix: Split BEMaS short term roadworks on subsequent days into multiple roadworks (#269)
- Add healthcheck to dagster image (#267)
- Fix: [Fix jpg delete for webcams](https://github.com/mobidata-bw/ipl-dagster-pipeline/commit/2691a35967209f1cfb5d936eb0757da145e2efc5)
- Lamassu: add `is_virtual_station` to [`lamassu.py`](https://github.com/mobidata-bw/ipl-dagster-pipeline/blob/78785cf42e5700a9fbfd32a77ee672f2df955e9c/pipeline/sources/lamassu.py#L36)

## 2025-07-21

- [use mtime at webcam import](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/222)


## 2025-07-07

- add CSS styling to [webcam overview page](https://api.mobidata-bw.de/webcam/overview/)


## 2025-06-06

- ⚠️ Change to Python 3.12 as the base python version
- ⚠️ Webcams: extended and breaking approach with symlinking an index page. This comes with an extended sync system,
  requiring new env vars: `$IPL_WEBCAM_IMAGE_PATH` and `$IPL_WEBCAM_SYMLINK_PATH`. As there are relative symlinks
  between the two of them, please ensure that the host stucture is the same as the container structure when mounting
  these two paths.


## 2025-05-09

- GTFS import: Allow manually resolving a domain name using `$IPL_GTFS_IMPORTER_EXTRA_HOST_HOSTNAME` & `$IPL_GTFS_IMPORTER_EXTRA_HOST_IP`.
  - To make the GTFS import work with the *MobiData-BW IPL deployment*, where we must manually resolve the GTFS server's domain.
    - This is the `ipl-dagster-pipeline` equivalent to [`ipl-orchestration#62fb7e2`](https://github.com/mobidata-bw/ipl-orchestration/commit/62fb7e28aeaee1ad88914ce7004be1cda539abec) and  [`ipl-orchestration#07cc70f`](https://github.com/mobidata-bw/ipl-orchestration/commit/07cc70fca8af543315722d5cd93fad84e0073429).


## 2025-03-12
- Fix: on startup, (force) terminate runs still in started/starting state, as dagster doesn't terminate them cleanly on shutdown (https://github.com/mobidata-bw/ipl-dagster-pipeline/commit/81135abf8f80a4ba49f16fbcf24a6496a5bc48dc).
- Fix: enable run monitoring to terminate jobs hanging on startup/cancellation (after 180s) or running for more than 6h (https://github.com/mobidata-bw/ipl-dagster-pipeline/commit/7defa4d7ec22f69595e2de2ad0ee3c49bd22dc90)
    - ⚠️ NOTE: note this config needs to be replicated in case you use ipl-dagster-pipeline with an externally mounted dagster config.
- Chore: [update to Dagster 1.10.2.](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/188)
- Switch from deprecated `AutoMaterialization` and `FreshnessPolicy` to `AutomationCondition`. Assets will now be materialized on a cronlike schedule and eagerly on startup (in case they did not exist before).


## 2025-01-28
- Fix: [create primary key if missing](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/182)
- Fix: [only push roadworks with geom_type LineString to postgis](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/184)


## 2024-12-03

- Fix [webcam cleanup](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/180)


## 2024-11-04

- addition: Add the ability to [download webcam images](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/177)
  with [configurable worker count](https://github.com/mobidata-bw/ipl-dagster-pipeline/pull/179)

## 2024-10-29

- GTFS import: Mount local (modified) `download.sh` into `postgis-gtfs-importer` container.
    - ⚠️ `$IPL_GTFS_IMPORTER_HOST_CUSTOM_SCRIPTS_DIR` must contain a `download.sh`, so if it doesn't, this is a breaking change!
    - This is the `ipl-dagster-pipeline` equivalent to [`ipl-orchestration#fd42328`](https://github.com/mobidata-bw/ipl-orchestration/commit/fd423288ac8d1a1902ebfed60339f1fe120ce508).

## 2024-10-01

- GTFS import: adapt to [`postgis-gtfs-importer:v4-2024-09-24T15.06.43-9a66d7d` image](https://github.com/mobidata-bw/postgis-gtfs-importer/pkgs/container/postgis-gtfs-importer/278891924?tag=v4-2024-09-24T15.06.43-9a66d7d) (21449e7)
    - This is the `ipl-dagster-pipeline` equivalent to [`ipl-orchestration#726e765`](https://github.com/mobidata-bw/ipl-orchestration/commit/726e7650820adf848cd79787946340ee7c4cf02f).
- GTFS import: don't remove redundant stops (6a46a63)

## 2024-09-06
- addition: `sharing_vehicle` table now also contains a `station_id`

## 2024-07-05
- change: reduce CPU shares of GTFS import to 512 (#140)
- change: bump dagster to v1.7.12 and dagster-docker to v0.23.12 (#160)

## 2024-06-26
- change: `sharing_station.capacity` is changed to an integer field, `vehicle.max_range_meters` and `vehicle.current_range_meters`, according to the [GBFS spec](https://github.com/MobilityData/gbfs/blob/cd75662c25180f68f76237f88a861d82e940cf3b/gbfs.md?plain=1#L1044), to float.
- change: `sharing_station_status` now reports vehicle availability for the feed's predominant `form_factor`, even for station, which don't have `vehicle_types_available` explicitly stated. Note: this requires, that all `vehicle_types` in `vehicle_types.json` declare the same `form_factor`.
