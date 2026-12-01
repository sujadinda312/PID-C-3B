# PID-C-3B — Project Plan

**Topic:** 3B — Open-Field Irrigation  
**Status:** Group design baseline; implementation and `docker-compose.yml` are not yet complete.  
**Domain glossary:** [CONTEXT.md](../CONTEXT.md)

This plan turns the agreed design into component contracts, work ownership, milestones, and tests. Values marked **simulation** are for a reproducible class demo, not agronomic advice or a real irrigation control system.

## 1. Goal and scope

Build a local, reproducible data pipeline that simulates an open-field farm, transports telemetry through MQTT and Kafka, computes real-time windows and alerts with Spark Structured Streaming, preserves raw events in MongoDB, and uses Airflow/Pandas to load a PostgreSQL star schema for Grafana.

The signature challenge is a daily water-balance irrigation scheduler. It creates a recommendation when modeled block deficit reaches its configured threshold, postpones it during detected rain, and drives a simulated valve only. No physical device or real field is controlled.

## 2. Agreed domain model and parameters

| Item | Agreed baseline |
|---|---|
| Crop and site | Maize (jagung); fictional site at latitude -7.5 degrees |
| Reference ET | Daily Hargreaves-Samani ET0 from daily Tmin/Tmax, Tmean, and extraterrestrial radiation for latitude/date |
| Crop coefficient | Fixed Kc = 1.20 as a mid-season approximation; stored in MySQL and labelled as a simplification |
| Block layout | 6 irrigation blocks, 200 m2 each, one simulated valve and two soil sensors per block |
| Sensor depths | BLK-01/04: 10+30 cm; BLK-02/05: 30+60 cm; BLK-03/06: 60+10 cm |
| Weather coverage | AREA-01 / WX-01 covers BLK-01 through BLK-03; AREA-02 / WX-02 covers BLK-04 through BLK-06 |
| Initial deficit | 0 mm at the beginning of the seven-day backfill; use a fixed seed and include a dry spell and a rain-delay scenario |
| Trigger | Deficit >= 20 mm; a configurable simulation threshold, not a universal crop recommendation |
| Valve simulation | 40 L/min nominal flow; maximum 60 minutes open per cycle; 30-minute rest; maximum 3 cycles per block/day |
| Rain rule | If measured rain >= 1 mm in the preceding hour, defer for 6 hours; repeat checks until clear |
| Schedule | Compute the previous complete WIB day at 06:00 WIB. Actual water delivered today reduces the current modeled deficit after each measured cycle. Carry any remaining deficit into the next day. |
| Soil moisture | 15-45% VWC is the normal operating range for alerts. Use measurements per depth; the cross-depth block average is display-only, not an alert or scheduler input. |
| Units | ET, rain, and deficit in mm; area in m2; flow in L/min; water volume in litres. 1 L/m2 = 1 mm. |

FAO-56 lists maize mid-season Kc as 1.20 ([Chapter 6](https://www.fao.org/4/X0490E/x0490e0b.htm)). A single fixed Kc does not model the full crop season. Record this limitation in the report. The 20 mm trigger, block areas, and valve behaviour are synthetic configuration values.

### Water-balance rule

Use the simplified daily model:

```text
ETc_t = ET0_t * Kc
irrigation_mm_t = actual_irrigation_litres_t / block_area_m2
D_t = max(0, D_(t-1) + ETc_t - measured_rain_mm_t - irrigation_mm_t)
```

The model subtracts measured rain directly and does not model effective rainfall, runoff, infiltration efficiency, soil texture, root-zone capacity, or waterlogging. Soil moisture is a validation/alert signal, not the scheduler's source of deficit. If `D >= 20 mm`, the recommendation targets 0 mm deficit. For a 200 m2 block at 20 mm, the requested volume is 4,000 L. At 40 L/min, one 60-minute cycle supplies 2,400 L and the remaining 1,600 L requires a second 40-minute cycle, subject to the 30-minute rest and rain checks.

## 3. Device inventory and identifiers

| Device type | Count | Data | Identifier example |
|---|---:|---|---|
| Soil sensor | 12 | `moisture_pct`, `soil_temp_c`; depth is master data | `SOIL-BLK-01-D10` |
| Weather station | 2 | `air_temp_c`, `humidity_pct`, `wind_ms`, `rain_mm`, `solar_wm2` | `WX-01` |
| Irrigation valve | 6 | `valve_open`, `flow_lpm` | `VALVE-BLK-01` |

The six blocks have two sensors each. The selected depth-pair layout gives four sensors at each of 10, 30, and 60 cm. `depth_cm` belongs to the device master record in MySQL. Use `BLK-01`…`BLK-06` as block identifiers and `AREA-01`/`AREA-02` for weather areas. Maintain a MySQL mapping from each weather area to its three blocks; do not duplicate raw weather messages per block.

All 20 devices publish approximately one message per second in live mode. Seven days at that base rate is 20 x 86,400 x 7 = **12,096,000 base telemetry messages**, before duplicate injection.

## 4. Message and topic contracts

Every telemetry JSON has `event_id`, `device_id`, `device_type`, `zone_id`, `timestamp`, and `data`. Keep units in field names. `zone_id` is `BLK-xx` for soil/valve devices and `AREA-xx` for weather stations. Event IDs are stable for a generated event; an injected duplicate reuses the original ID and payload.

Soil example:

```json
{
  "event_id": "SOIL-BLK-01-D10:000001",
  "device_id": "SOIL-BLK-01-D10",
  "device_type": "soil_sensor",
  "zone_id": "BLK-01",
  "timestamp": "2026-12-01T00:00:00Z",
  "data": { "moisture_pct": 32.1, "soil_temp_c": 24.6 }
}
```

The other `data` shapes are:

- `weather_station`: `air_temp_c`, `humidity_pct`, `wind_ms`, `rain_mm`, `solar_wm2`.
- `irrigation_valve`: `valve_open`, `flow_lpm`.

Use these shared topic names:

| Transport | Topic |
|---|---|
| MQTT telemetry | `pid/irigasi/v1/{device_type}/{zone_id}/{device_id}` |
| Kafka raw telemetry | `pid.irigasi.telemetry.raw` |
| Kafka 5-minute metrics | `pid.irigasi.metrics.5m` |
| Kafka 30-minute metrics | `pid.irigasi.metrics.30m` |
| Kafka alerts | `pid.irigasi.alerts` |
| Kafka irrigation commands | `pid.irigasi.recommendations` |

The bridge owns MQTT-to-Kafka naming and serialization. Consumers must not silently rename fields or units. A recommendation carries `recommendation_id`, `block_id`, trigger deficit, requested litres, creation time, and the linked day. Each valve cycle has its own `cycle_id` and the parent `recommendation_id`.

## 5. Data quality and historical backfill

Inject exactly three controlled fault types with a fixed seed and no overlap:

1. **Timestamp format inconsistency:** vary supported forms (ISO-8601 UTC, ISO-8601 with `+07:00`, epoch seconds/milliseconds, and a naive local time). Normalize to UTC. Treat a timestamp with no offset as WIB because the simulator generated it that way; quarantine and count values that cannot be parsed.
2. **Duplicate message:** emit an extra copy with the same `event_id` and payload. Keep both in raw storage; deduplicate the clean dataset and count the removed copy.
3. **Physically impossible VWC:** set `moisture_pct` to 120 for selected soil sensor events. Physical plausibility is 0-100%; values outside the normal 15-45% range but within physical bounds remain valid measurements and can alert.

Each fault type is targeted at 1% of the final raw output count. Timestamp faults may use any device; outliers are selected only from soil events; duplicates add copies. Counts are calculated deterministically from the final output count, and fault types never overlap. For 12,096,000 base messages, the expected duplicate additions are about 122,182, for about 12,218,182 total raw messages; timestamp and outlier targets are each about 1% of that final count. The generator writes an audit manifest/counters separately from the telemetry payload so detection cannot read the answer from the message.

MongoDB retains raw records unchanged. Pandas ETL normalizes supported timestamps, detects duplicate IDs, excludes duplicates from clean facts, and quarantines unparseable timestamps and physically impossible values. Persist per-run counts for **inserted, detected, cleaned/deduplicated, and quarantined** records. The test target is detected count = injected count for every fault type; report any difference rather than hiding it. Commit only a small sample for tests, never the full seven-day dataset or database volumes.

Backfill mode uses the same deterministic simulator/schema and loads the full seven-day raw set to MongoDB in bounded chunks for Airflow/DW processing. Live mode proves MQTT -> bridge -> Kafka -> Spark and the Kafka-to-Mongo sink at 1 Hz/device. Owner B (Muhammad Raiz Belyaa) confirms with the instructor before W5 that chunked MongoDB backfill satisfies the historical-data requirement. If it is rejected, replay the backfill through Kafka in bounded chunks.

## 6. Streaming, alerts, and dashboard

Spark Structured Streaming uses normalized event time and a 10-minute watermark. Events later than the watermark remain in raw storage and are reported separately; they do not revise closed windows.

- Calculate 5- and 30-minute soil metrics per block and depth. A cross-depth average may be shown only as a secondary block summary.
- Aggregate weather metrics by `AREA-xx`; map the values to blocks through the MySQL weather-area mapping.
- Integrate valve flow over event intervals (`flow_lpm * seconds / 60`) for measured litres per window and block.
- Alert when a valid soil sensor first enters below 15% or above 45% VWC. Emit one alert per excursion episode; reset the state after a valid reading returns to the normal range. Physically impossible values are quality quarantine, not normal agronomic alerts.
- Write real-time windows and alerts to separate PostgreSQL realtime tables. Grafana reads these tables for live panels and warehouse facts for historical panels.

## 7. Signature scheduler and simulated actuator

The irrigation rules live in a testable Python domain module called by an Airflow signature DAG. The daily decision runs at 06:00 WIB after the previous local day is complete. If rain >= 1 mm in the preceding hour, record a deferral and create a continuation for six hours later. Repeat while rain is detected; do not make a second daily recommendation during a retry.

When a recommendation is due, Airflow publishes it to `pid.irigasi.recommendations`. A simulated actuator consumes the command, opens the matching simulated valve for at most 60 minutes per cycle at a nominal 40 L/min, waits 30 minutes between cycles, and emits valve/flow telemetry through MQTT. Stop when the target deficit is 0, rain is detected at a check, or three cycles have run that day. Link each cycle to the parent recommendation. Carry any remaining deficit to the next day. No command reaches physical hardware.

Airflow schedule:

| DAG | Schedule | Work |
|---|---|---|
| `irrigation_signature` | Daily 06:00 WIB plus deferred continuation at +6 hours when rain delays a pending recommendation | Calculate the prior-day balance, decide, defer/recheck, and publish simulated recommendation commands |
| `warehouse_etl` | Daily 07:00 WIB | Process the previous complete WIB day from Mongo raw, run Pandas data quality, and load PostgreSQL dimensions/facts idempotently |

The seven-day backfill invokes the same balance/rule functions so historical recommendations can be reproduced and loaded into the warehouse.

## 8. Storage and warehouse model

- **MySQL master data:** blocks/area, crop and Kc, deficit threshold, devices/depth, weather-area-to-block mapping, valve flow/configuration.
- **MongoDB raw:** original telemetry, including injected faults and duplicates.
- **PostgreSQL:** separate `realtime` and `warehouse` schemas.
- **Airflow/Pandas:** reads Mongo raw and MySQL master data; writes quality results, dimensions, and facts to PostgreSQL.
- **Grafana:** reads live metrics/alerts and historical facts from PostgreSQL.

Minimum star schema and grain:

| Table | Grain / purpose |
|---|---|
| `dim_date` | One row per WIB calendar date |
| `dim_block` | One row per irrigation block, including area |
| `dim_crop` | One row per crop/configuration, including Kc |
| `dim_device` | One row per device, including type and soil depth where applicable |
| `dim_weather_area` | One row per weather area/station mapping |
| `fact_water_balance_daily` | One row per block and WIB date; ET0, ETc, rain, start/end deficit, actual irrigation, recommendation count |
| `fact_irrigation_recommendation` | One row per recommendation; trigger deficit, requested volume, decision/deferral status |
| `fact_irrigation_cycle` | One row per simulated valve cycle; parent recommendation, duration, and measured litres |
| `fact_alert` | One row per alert episode for historical alert analysis |

Required report queries: identify blocks with the most time/out-of-range soil readings and show recommendations plus actual litres per block/day. Use stable keys and idempotent upserts so rerunning an Airflow interval does not duplicate facts.

## 9. Team ownership

The three owners lead balanced workstreams. Each owner is responsible for implementation, focused tests, component documentation, at least one visible commit, an individual reflection, and being able to explain their contribution. Shared contracts and end-to-end integration are reviewed together.

| Owner | Primary ownership |
|---|---|
| Adinda Eka Suja Pertiwi (A) | Simulator and controlled fault injection; MQTT-to-Kafka bridge; Spark windows and alerts |
| Muhammad Raiz Belyaa (B) | MongoDB raw sink and MySQL master data; Pandas data quality/ETL; Airflow DAGs; PostgreSQL warehouse |
| Michella Alya Carol (C) | Water-balance rules and irrigation scheduler; simulated actuator; Grafana; Docker Compose and end-to-end integration |

Owner B (Muhammad Raiz Belyaa) confirms with the instructor before W5 that chunked MongoDB backfill satisfies the historical-data requirement. If it is rejected, the team switches to replaying the backfill through Kafka in bounded chunks. The seven-day backfill volume and storage/time cost are measured before the full run.

## 10. Milestones and acceptance tests

### Test approach

- Unit tests exercise water-balance behavior through inputs and outputs, including deficit thresholds, rainfall deferrals, requested irrigation volume, and valve-cycle limits.
- A Docker Compose end-to-end acceptance suite uses a small deterministic fixture and verifies observable results across raw MongoDB storage, real-time aggregates and alerts, data-quality counts, warehouse facts, irrigation recommendations, and simulated valve cycles.
- The full seven-day backfill is a separate scale and reproducibility run, not part of the small routine acceptance fixture.
- The repository currently has no implementation or test suite; these test seams are to be added with the corresponding components.

### W1 — Proposal

- Architecture diagram, device inventory, message schema, variant, and A/B/C ownership are recorded.
- Owner B (Muhammad Raiz Belyaa) confirms the 1 Hz seven-day backfill volume and bulk-Mongo interpretation with the instructor before W5; replay through Kafka if rejected.

### W3 — Checkpoint 1

- Docker Compose starts MQTT, bridge, Kafka, Spark, MongoDB, MySQL, Airflow, PostgreSQL, and Grafana locally.
- 20 simulated devices sustain about one message/second/device in live mode; verify a one-minute run produces about 1,200 base messages.
- Spark exposes 5- and 30-minute event-time metrics and state-transition alerts; raw telemetry is visible in MongoDB.

### W5 — Checkpoint 2

- Seven-day backfill yields 12,096,000 base events, plus deterministic fault copies, with data for all seven WIB dates in the warehouse.
- Airflow/Pandas runs from backfill and scheduled intervals; clean, duplicate, and quarantine counts are reproducible and idempotent.
- Star schema is populated; Grafana shows both current windows/alerts and historical facts.
- Rule tests prove: 20 mm deficit on a 200 m2 block requests 4,000 L; 40 L/min produces a 2,400 L maximum first cycle and a 1,600 L second cycle; rain at/above the gate defers and retries after six hours.

### W6 — Final

- `docker compose up --build` works from the README without manual repair or cloud services.
- Demo traces one event from simulator to dashboard, one quality fault from injection to report/quarantine, and one recommendation through a simulated valve cycle.
- `laporan.md` includes architecture, payload, star schema, injected-vs-caught quality counts, signature results, three evidence-based findings, and AI-use disclosure.
- `slides.pdf`, a <=5-minute demo video/link, and one reflection per member are in the repository.

## 11. Implementation order and open risks

1. Add repository hygiene (`.gitignore`, `.env.example`) and agree the event contract/config names.
2. Build deterministic device registry and simulator; test 20-device live rate and fault audit counters.
3. Integrate MQTT bridge, Kafka, raw Mongo consumer, and Spark event-time windows.
4. Add MySQL master seed data and chunked seven-day backfill; measure disk/time on a representative local machine before the full run.
5. Implement Pandas quality/ETL, idempotent Airflow DAGs, and PostgreSQL star schema.
6. Implement and test the water-balance module, Airflow signature/deferred rain workflow, recommendation topic, and simulated actuator loop.
7. Integrate Grafana, Docker Compose health checks, reproducibility steps, and reports.

**Risks to verify early:** the full backfill is over 12 million base messages and requires chunked writes; the instructor should confirm bulk Mongo backfill is acceptable; the fixed mid-season Kc and 20 mm threshold are simplified demo assumptions; device-specific seed parameters still need to be recorded by the team.

## 12. Repository hygiene

Keep secrets in local `.env` files only; commit `.env.example` with placeholder variable names. Do not commit credentials, Mongo/PostgreSQL/MySQL volumes, virtual environments, logs, or the full generated backfill. Document all AI-assisted sections and tools in `laporan.md`; every member must understand their own contribution.
