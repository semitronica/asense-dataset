---
license: other
license_name: todo
pretty_name: Asense ASENSE00000005 reference sensor
tags:
- structural-health-monitoring
- accelerometer
- gyroscope
- inclinometer
- iot
- time-series
size_categories:
- 100K<n<1M
configs:
- config_name: acc
  data_files: data/acc/*.parquet
- config_name: gyr
  data_files: data/gyr/*.parquet
- config_name: ain
  data_files: data/ain/*.parquet
- config_name: fft
  data_files: data/fft/*.parquet
- config_name: data
  data_files: data/data/*.parquet
- config_name: connected
  data_files: data/connected/*.parquet
---

# Asense ASENSE00000005: one reference sensor, full history

This dataset holds every record that the Asense cloud stored for one device, ASENSE00000005, between August 2025 and October 2026. Asense is a wireless tilt and vibration sensor made by Semitronica for structural and geotechnical monitoring. ASENSE00000005 is a stationary reference unit: it was never fixed to a moving structure, so its vibration records are mostly the sensor's own noise floor. Its tilt, temperature, supply voltage and connection records are real.

That makes the data useful for three things: measuring the noise floor of the accelerometer and gyroscope, testing processing code (pagination, decoding, FFT, operational modal analysis pipelines) on real packets, and studying long-term tilt and temperature drift of a sensor at rest.

## How it was made

The records were exported once from the device's DynamoDB tables with paginated `Query` on `id = ASENSE00000005` (100 items per page). The export script is `export.py` in this repository. No other device's data is included.

| Table | Items | Query pages | Read units | First valid time (UTC) | Last time (UTC) |
|---|---:|---:|---:|---|---|
| acc | 98,795 | 989 | 12,469.0 | 2025-11-23 22:39 | 2026-10-28 17:55 |
| gyr | 98,763 | 988 | 11,325.5 | 2025-11-23 22:39 | 2026-10-28 17:55 |
| ain | 14,063 | 141 | 1,121.0 | 2025-11-23 23:01 | 2025-12-16 16:04 |
| fft | 63 | 1 | 5.0 | 2025-11-23 12:03 | 2025-12-17 21:55 |
| data | 5,469 | 55 | 218.5 | 2025-08-29 23:01 | 2026-09-27 02:01 |
| connected | 2,818 | 29 | 14.5 | 2026-04-10 10:02 | 2026-09-25 11:02 |
| env | 0 | 1 | 0.5 | no records for this device | |

Total: 219,971 items, 25,154 consumed read units. The dataset stops before 2026-10-28 18:01 UTC, when a firmware change started storing `data` values in a different unit; the 34 records from after that point (16 acc, 16 gyr, 2 data) are left out. Some packets carry a device clock that had not been set yet, so their `time` lies in January 1970 (1,424 in acc, 1,424 in gyr, 1 in data). They are kept as stored; filter `time > 1.6e12` to drop them.

## Files and schema

Each table is a folder of Snappy-compressed Parquet files, `data/<table>/part-NNNNN.parquet`, sorted by `time`. All folders share one schema: the columns of the Asense data lake table `iot_parquet_data` (names and types as in its Glue definition), followed by a few fields the lake lacks. Columns that a table does not use are null.

| Column | Type | Tables | Meaning |
|---|---|---|---|
| `id` | string | all | Device id, always `ASENSE00000005` |
| `time` | int64 | all | Unix time in ms. For acc, gyr and ain it is the time of the last sample in the packet |
| `time_broker` | int64 | all but connected | Unix ms when the MQTT broker received the packet |
| `utc` | int64 | all but connected | Device timestamp, Unix ms |
| `seq` | int64 | acc, gyr, ain | Packet sequence number within one recording |
| `scale` | double | acc, gyr, ain, fft, data | Range code, see Units |
| `scaler` | double | ain | Analog input scaler as sent by the device |
| `odr` | int64 | acc, gyr, ain, fft, data | Output data rate in Hz (50 here) |
| `axis` | int64 | fft | 0 = x, 1 = y, 2 = z |
| `axyz` | list<double> | acc | Raw accelerometer counts, interleaved x, y, z (64 samples per packet) |
| `gxyz` | list<double> | gyr | Raw gyroscope counts, interleaved x, y, z |
| `ain` | list<double> | ain | Raw analog input values, interleaved a, b |
| `fft` | list<double> | fft | Raw spectrum magnitudes, 201 bins |
| `tamb` | double | acc, ain, data | Temperature in °C |
| `w_s`, `w_d`, `w_s_avg`, `w_s_max`, `w_d_max` | double | acc, ain, data | Wind inputs. No anemometer was connected: speeds are zero and the direction codes (0 or 4) carry no meaning |
| `aavg*`, `amin*`, `amax*` | double | data | Hourly mean, minimum and maximum acceleration per axis, raw |
| `mx1` .. `mz2` | double | data | Magnitudes of the two largest spectral peaks per axis, raw |
| `nx1` .. `nz2` | double | data | Bin numbers of those peaks |
| `theta`, `phi` | double | data | Tilt angles, raw |
| `in_a`, `in_b` | double | data | Hourly analog input values |
| `lat`, `long`, `alt` | double | data | GPS position reported by the device |
| `vdd` | double | data | Supply voltage in mV |
| `ttl` | int64 | connected | Record expiry, Unix seconds |
| `partition_type` | string | all | Source table (the lake's partition key) |
| `extra_json` | string | all | Any stored field not listed above, as JSON (empty in this export) |

The `connected` table has one row per connection the device made to the cloud.

## Units

The values are stored as the device sends them. The Asense API converts them as follows, and the same formulas apply here.

- Acceleration in g: `count × scale × 2^-15`, with `scale = 2` (±2 g range). The hourly `aavg`, `amin` and `amax` use `× scale × 2^-24`.
- Angular rate in °/s: `count × s × 2^-15`, where `s = 2000 / 2^scale` for `scale < 14`, `2000 / 2^7` for `scale = 15` (the value in this dataset) and `2000 / 2^6` for `scale = 31`.
- Sample times inside a packet: the last sample is at `time`, the one before it `1000 / odr` ms earlier, and so on.
- Analog inputs: `value × scale`.
- Spectrum: magnitude `value × scale × 2^-15`. The API places bin `i` at `i / 1024 × 50` Hz; the peak bin numbers `n*` in the hourly records use a step of `odr / 1024` Hz.
- Tilt: `theta` and `phi` × 2^-24.
- Wind speed `× 0.01` and wind direction `× 360 / 16` degrees, where a wind sensor is fitted.

## What is not in it

There is no radio signal strength field in this device's records, and the `env` table (environmental sensors) has no records for it. Battery state is only available as the supply voltage `vdd`, which stays at 3008 mV.

## Licence

To be decided; see `LICENSE`.
