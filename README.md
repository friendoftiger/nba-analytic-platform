# Big Data Architecture

## Overview
Big Data Architecture is a Lambda Architecture demo for viewing NBA player statistics from the 2024-2025 season.

The original project combines batch processing, speed processing, a serving layer, and a Node.js web application. For public/local use, the web app can run directly from the included CSV files, so users do not need to recreate the original Hadoop, Hive, HBase, Kafka, and Spark environment.

## Architecture

### Batch Layer
The batch layer stores historical player statistics from before December 1, 2024.

- `player_stats_batch.py` fetches player statistics with `nba_api`.
- `player_stats_batch.csv` stores the generated batch dataset.
- In the original cluster deployment, this data was loaded through HDFS, Hive, ORC, and HBase.

### Speed Layer
The speed layer represents newer daily game statistics.

- `player_stats_speed.py` fetches updated player statistics with `nba_api`.
- `player_stats_speed.csv` stores the generated speed-layer dataset.
- `producer.py` was used to publish updated player stats to Kafka in the original deployment.

### Serving Layer
The serving layer combines batch and speed views into queryable player statistics.

- `StreamPlayerStats.scala` reads batch data from HBase and speed data from Kafka.
- The combined results are written to the serving HBase table in the original deployment.
- For local demo mode, `app.js` combines the included CSV files directly.

### Web Application
The web application lets users search for a player by name and view total and per-game statistics.

- `app.js` runs the Express server.
- `public/index.html` provides the search form.
- `result.mustache` renders the player statistics page.

## Run Locally

Install dependencies:

```bash
npm install
```

Start the web app:

```bash
npm start
```

Stop the web app:

```text
Press Ctrl+C in the terminal where npm start is running.
```

Open the app:

```text
http://localhost:3042
```

Try one of these exact player names:

```text
Stephen Curry
Nikola Jokić
LeBron James
```

By default, the local app reads from:

- `player_stats_batch.csv`
- `player_stats_speed.csv`

## Run With HBase

If you have an HBase REST endpoint available, you can run the web app against HBase instead of the local CSV files:

```bash
node app.js 3042 https://your-hbase-rest-host/hbaserest
```

The app expects player stats in the `pengyue_server_hbase` table using the `info` column family.

## Project Structure

```text
big-data-architecture/
  app.js
  public/index.html
  result.mustache
  player_stats_batch.csv
  player_stats_speed.csv
  player_stats_batch.py
  player_stats_speed.py
  producer.py
  StreamPlayerStats.scala
  package.json
```
