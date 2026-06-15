from nba_api.stats.endpoints import playergamelogs
from nba_api.stats.static import players
import pandas as pd
from datetime import datetime
import time
import pandas as pd
from nba_api.stats.static import players

# Load the CSV file
file_path = 'player_list.csv'
player_list_df = pd.read_csv(file_path)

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

# Initialize a DataFrame to store aggregated stats
player_stats = []

# Define the season and date filter
season = '2024-25'
cutoff_date = datetime(2024, 12, 1)

# Fetch game logs for each player
for player_id in player_ids:
    print(f"Fetching stats for player: {player_id}")
    try:
        logs = playergamelogs.PlayerGameLogs(season_nullable=season, player_id_nullable=player_id)
        # time.sleep(1)
        game_logs_df = logs.get_data_frames()[0]
        
        # Convert GAME_DATE to datetime and filter by cutoff date
        game_logs_df['GAME_DATE'] = pd.to_datetime(game_logs_df['GAME_DATE'])
        filtered_logs = game_logs_df[game_logs_df['GAME_DATE'] < cutoff_date]
        
        # Aggregate total stats
        total_stats = {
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
        
        print(total_stats)
        player_stats.append(total_stats)
    except KeyError:
        print(f"No game logs or unexpected response for player_id: {player_id}")
    except Exception as e:
        print(f"Error processing player_id: {player_id}")

# Convert to DataFrame for easy viewing
player_stats_df = pd.DataFrame(player_stats)

# Save to CSV or display
player_stats_df.to_csv('player_stats_batch.csv', index=False)
# print(player_stats_df)
