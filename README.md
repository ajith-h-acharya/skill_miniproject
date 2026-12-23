# Citi Bike trip analysis with PySpark

Ajith | 4SF25CI014  
Sahyadri College of Engineering and Management

## Problem

When do members and casual riders start the most trips, and how long is a typical ride on weekdays and weekends? I also checked how often a bike was returned to its starting station.

## Data and setup

The [Citi Bike trip history](https://citibikenyc.com/system-data) records one ride per row. I used all five [September](https://s3.amazonaws.com/tripdata/202409-citibike-tripdata.zip) and six [October](https://s3.amazonaws.com/tripdata/202410-citibike-tripdata.zip) CSV files for New York City in 2024. The uncompressed files total 1,983,128,471 bytes (1.98 GB), with 10,147,952 records and 13 columns. Each row includes a ride ID, bike and rider types, start and end times, stations and coordinates.

I ran the notebook locally with Python 3.13, PySpark 3.5.5 and Java 17. To repeat it, extract the 11 CSV files directly into a folder called `trips` beside the notebook. Open the notebook in that directory with a PySpark kernel and run all cells in order. On my Windows laptop I used the [GlobalMentor local filesystem adapter](https://repo.maven.apache.org/maven2/com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/) because native Hadoop utilities were unavailable. The first cell uses that local setup only when present.

## Reading and cleaning

I inspected the inferred types, sample rows and column names before defining the schema. Station codes identify places, so I kept them as strings to preserve letters and trailing zeros. Timestamps retain fractional seconds and coordinates use doubles.

I read the comma-separated files with headers and empty fields as nulls. PERMISSIVE keeps a failed line in `_corrupt_record` for inspection. I cached the parsed data before querying that field. Spark flagged zero malformed records. The inferred types matched the 13 source fields. Defining them explicitly makes the result consistent across files.

No ride IDs or timestamps were missing. I checked for non-positive durations and found none. The only rider labels were member and casual, and both groups used classic and electric bikes. Grouping by ride ID showed no duplicates. The count was 10,147,952 both before and after dropDuplicates.

There were 9,042 missing start names and 28,818 missing end names. I used Unknown for the names. I left 9,042 start codes and 30,047 end codes missing because a made-up code could create a false station match. The original data lacked 9,042 start coordinate pairs and 30,016 end pairs. All non-null coordinates passed the global range test, but 64 end pairs were (0, 0), outside NYC. I cleared both fields on those rows. The result has 30,080 missing end pairs and no zero pairs. All trips remain usable for timing.

The files included 1,123 August starts. I retained them to cover the full archives. August is only a partial month, so it should not be compared with the two main months.

## Transformations

- I filtered out failed parses and non-positive time intervals, then dropped the temporary error column. This keeps the duration calculation meaningful.
- I renamed member_casual to rider_type, trimmed spaces and converted labels to lowercase to keep group names consistent.
- I converted timestamps to seconds, subtracted the start from the end and divided by 60. I kept fractional minutes until reporting.
- I extracted the month for monthly comparisons, hour for peak demand and day of week to separate weekends from weekdays.
- I compared station IDs to classify returns to the same station, trips between stations and trips with unknown endpoints.
- I grouped rides by rider and day type, named the summary columns and calculated counts, means and approximate medians. The median reduces the influence of unusually long rides.
- I sorted hourly counts within each rider group to find the busiest start times. A ride count measures trips, not individual riders.

## Findings

The busiest start hour for both groups was 5 to 6 pm New York time, with 783,532 member rides and 184,767 casual rides. This suggests checking bike availability before 5 pm. Trip counts alone cannot show whether a station ran out of bikes.

Casual rides had longer approximate median durations on weekdays (12.26 minutes versus 8.50 for members) and weekends (14.66 versus 9.12). Both groups rode longer on weekends. The casual weekend mean was 22.76 minutes, well above the median, so the mean alone gives a poor picture of a typical trip.

The same-station count was 105,553 for September starts and 100,102 for October starts. Trips without both station IDs were counted separately.

## Parquet check

I wrote the full cleaned ride table to `bike_parquet` in overwrite mode so a rerun replaces the old output. Parquet stores types, compresses data by column and lets Spark read only the requested columns. A CSV reader has to parse text.

Spark wrote 40 Snappy Parquet parts totaling 559,613,476 bytes. Reading them back returned all 10,147,952 rides. The 18 column names, order and data types matched the final DataFrame. The source had 13 columns. See [the output folder](parquet-output.png).

