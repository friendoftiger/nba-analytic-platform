import csv
import json
import os
from kafka import KafkaProducer

# Kafka configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "pengyue_player")

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# File containing player stats
CSV_FILE = "player_stats_speed.csv"

def main():
    with open(CSV_FILE, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Convert numeric fields from string to int as needed
            message = {
                'player_id': int(row['player_id']),
                'player_name': row['player_name'],
                'total_games': int(row['total_games']),
                'total_minutes': int(row['total_minutes']),
                'total_points': int(row['total_points']),
                'total_rebounds': int(row['total_rebounds']),
                'total_assists': int(row['total_assists']),
                'total_steals': int(row['total_steals']),
                'total_blocks': int(row['total_blocks']),
                'total_field_goals': int(row['total_field_goals']),
                'total_field_goals_attempted': int(row['total_field_goals_attempted']),
                'total_3_point_goals': int(row['total_3_point_goals']),
                'total_3_point_goals_attempted': int(row['total_3_point_goals_attempted']),
                'total_free_throws': int(row['total_free_throws']),
                'total_free_throws_attempted': int(row['total_free_throws_attempted']),
                'total_plus_minus': int(row['total_plus_minus'])
            }

            # Send the message to Kafka
            producer.send(TOPIC_NAME, message)
            print(f"Sent data for player: {row['player_name']} to Kafka.")

    # Flush any remaining messages
    producer.flush()
    print("All messages sent.")

if __name__ == "__main__":
    main()
