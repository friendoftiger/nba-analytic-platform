from nba_api.stats.endpoints import playergamelogs
from nba_api.stats.static import players
from kafka import KafkaProducer
import pandas as pd
from datetime import datetime
import json
import os
import time

# Constants
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "pengyue_player")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
LAST_PROCESSED_FILE = "last_processed_date.txt"
PLAYER_LIST_FILE = "player_list.csv"
SEASON = "2024-25"

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Load the last processed date
def get_last_processed_date():
    if os.path.exists(LAST_PROCESSED_FILE):
        with open(LAST_PROCESSED_FILE, "r") as f:
            last_processed_date = datetime.strptime(f.read().strip(), "%Y-%m-%d")
            print(f"The last processed date is: {last_processed_date}")
            return last_processed_date
    print(f"The last processed date is: December 1, 2024")
    return datetime(2024, 12, 1)  # Default to December 1, 2024

# Save the last processed date
def update_last_processed_date(date):
    with open(LAST_PROCESSED_FILE, "w") as f:
        update_date = date.strftime("%Y-%m-%d")
        print(f"Last processed date is updated to {update_date}")
        f.write(date.strftime("%Y-%m-%d"))

# Get player ids from player list
def get_player_ids():
    # Load the CSV file
    player_list_df = pd.read_csv(PLAYER_LIST_FILE)

    # Extract player names from the DataFrame
    player_names = player_list_df.iloc[:, 0].tolist()

    # Get all NBA players data
    all_players = players.get_players()

    # Create a list to store player IDs and their corresponding names
    player_ids = []

    # Match names and fetch IDs
    for name in player_names:
        match = next((player for player in all_players if player['full_name'] == name), None)
        if match:
            player_ids.append(match['id'])
        else:
            print(f"No player_id found for player: {name}")  # If no match is found

    print(player_ids)
    return player_ids


# Fetch game logs for each player
def fetch_player_stats(player_id, cutoff_date):
        print(f"Fetching stats for player: {player_id}")
        try:
            logs = playergamelogs.PlayerGameLogs(season_nullable=SEASON, player_id_nullable=player_id)
            # time.sleep(1)
            game_logs_df = logs.get_data_frames()[0]
            
            # Convert GAME_DATE to datetime and filter by cutoff date
            game_logs_df['GAME_DATE'] = pd.to_datetime(game_logs_df['GAME_DATE'])
            filtered_logs = game_logs_df[game_logs_df['GAME_DATE'] >= cutoff_date]
            
            # Aggregate total stats
            player_stats = {
                'player_id': player_id,
                'player_name': filtered_logs['PLAYER_NAME'].iloc[0],
                'total_games': filtered_logs[filtered_logs['MIN'] > 0].shape[0],
                'total_minutes': round(filtered_logs['MIN'].sum()),
                'total_points': filtered_logs['PTS'].sum(),
                'total_rebounds': filtered_logs['REB'].sum(),
                'total_assists': filtered_logs['AST'].sum(),
                'total_steals': filtered_logs['STL'].sum(),
                'total_blocks': filtered_logs['BLK'].sum(),
                'total_field_goals': filtered_logs['FGM'].sum(),
                'total_field_goals_attempted': filtered_logs['FGA'].sum(),
                'total_3_point_goals': filtered_logs['FG3M'].sum(),
                'total_3_point_goals_attempted': filtered_logs['FG3A'].sum(),
                'total_free_throws': filtered_logs['FTM'].sum(),
                'total_free_throws_attempted': filtered_logs['FTA'].sum(),
                'total_plus_minus': filtered_logs['PLUS_MINUS'].sum(),
            }
            
            print(player_stats)
            return player_stats
        except KeyError:
            print(f"No game logs or unexpected response for player_id: {player_id}")
        except Exception as e:
            print(f"Error processing player_id: {player_id}")

# Send stats to Kafka
def send_to_kafka(player_stats):
    producer.send(TOPIC_NAME, player_stats)
    print(f"Produced stats for {player_stats['player_name']}")

# Main function
def main():
    print("Starting speed layer...")
    last_processed_date = get_last_processed_date()
    print(f"Last processed date: {last_processed_date}")

    player_ids = get_player_ids()
    for player_id in player_ids:
        player_stats = fetch_player_stats(player_id, last_processed_date)
        if player_stats:
            send_to_kafka(player_stats)
        else:
            print(f"No new stats to process for player {player_id}.")
    # Update the last processed date
    date = datetime.now()
    update_last_processed_date(date)
    print(f"Updated last processed date to {date}")

    print("Sleeping for 24 hours...")
    time.sleep(86400)  # Sleep for a day

if __name__ == "__main__":
    main()
