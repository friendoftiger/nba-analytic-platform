import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.streaming._
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Get, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import org.apache.log4j.{Level, Logger}

case class PlayerRecord(
  player_id: String,
  total_games: Int,
  total_minutes: Int,
  total_points: Int,
  total_rebounds: Int,
  total_assists: Int,
  total_steals: Int,
  total_blocks: Int,
  total_field_goals: Int,
  total_field_goals_attempted: Int,
  total_3_point_goals: Int,
  total_3_point_goals_attempted: Int,
  total_free_throws: Int,
  total_free_throws_attempted: Int,
  total_plus_minus: Int
)

object StreamPlayerStats {

  val FIELDS = Seq(
    "total_games",
    "total_minutes",
    "total_points",
    "total_rebounds",
    "total_assists",
    "total_steals",
    "total_blocks",
    "total_field_goals",
    "total_field_goals_attempted",
    "total_3_point_goals",
    "total_3_point_goals_attempted",
    "total_free_throws",
    "total_free_throws_attempted",
    "total_plus_minus"
  )

  val mapper = new ObjectMapper()
  mapper.registerModule(DefaultScalaModule)
  mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)

  // Create HBase configuration
  val hbaseConf: Configuration = HBaseConfiguration.create()

  // Adjust ZK quorum etc. as needed
  val hbaseConnection: Connection = ConnectionFactory.createConnection(hbaseConf)

  // Input table (old batch data)
  val batchTableName = TableName.valueOf("pengyue_batch_hbase")
  val batchTable: Table = hbaseConnection.getTable(batchTableName)

  // Output table (updated stats)
  val serverTableName = TableName.valueOf("pengyue_server_hbase")
  val serverTable: Table = hbaseConnection.getTable(serverTableName)

  // Set logger level to INFO
  Logger.getLogger("org").setLevel(Level.INFO)
  val logger = Logger.getLogger(getClass.getName)

  def updatePlayerStats(record: PlayerRecord): String = {
    try {
      val playerIdBytes = Bytes.toBytes(record.player_id)

      // Retrieve old data from batch table
      val get = new Get(playerIdBytes)
      val result = batchTable.get(get)

      // Convert old values to Int or 0 if missing
      def oldVal(field: String): Int = {
        val v = result.getValue(Bytes.toBytes("info"), Bytes.toBytes(field))
        if (v == null) 0 else Bytes.toString(v).toInt
      }

      // Retrieve player name from 'info' column family
      val playerNameBytes = Bytes.toBytes("player_name")
      val playerNameValue = result.getValue(Bytes.toBytes("info"), playerNameBytes)
      val playerName = if (playerNameValue == null) "Unknown" else Bytes.toString(playerNameValue)

      // Create a map of old values
      val oldValues = FIELDS.map(f => f -> oldVal(f)).toMap

      // Create a map of new values (old + record's values)
      val newValues = Map(
        "total_games" -> (oldValues("total_games") + record.total_games),
        "total_minutes" -> (oldValues("total_minutes") + record.total_minutes),
        "total_points" -> (oldValues("total_points") + record.total_points),
        "total_rebounds" -> (oldValues("total_rebounds") + record.total_rebounds),
        "total_assists" -> (oldValues("total_assists") + record.total_assists),
        "total_steals" -> (oldValues("total_steals") + record.total_steals),
        "total_blocks" -> (oldValues("total_blocks") + record.total_blocks),
        "total_field_goals" -> (oldValues("total_field_goals") + record.total_field_goals),
        "total_field_goals_attempted" -> (oldValues("total_field_goals_attempted") + record.total_field_goals_attempted),
        "total_3_point_goals" -> (oldValues("total_3_point_goals") + record.total_3_point_goals),
        "total_3_point_goals_attempted" -> (oldValues("total_3_point_goals_attempted") + record.total_3_point_goals_attempted),
        "total_free_throws" -> (oldValues("total_free_throws") + record.total_free_throws),
        "total_free_throws_attempted" -> (oldValues("total_free_throws_attempted") + record.total_free_throws_attempted),
        "total_plus_minus" -> (oldValues("total_plus_minus") + record.total_plus_minus)
      )

      // Put updated data into the server table
      val put = new Put(playerIdBytes)
      newValues.foreach { case (field, value) =>
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes(field), Bytes.toBytes(value.toString))
      }

      // Write player name under 'info' column family
      put.addColumn(Bytes.toBytes("info"), playerNameBytes, Bytes.toBytes(playerName))

      serverTable.put(put)

      val message = s"Updated player_id: ${record.player_id} with new cumulative stats."
      logger.info(message)
      message
    } catch {
      case e: Exception =>
        logger.error(s"Error updating player_id: ${record.player_id}", e)
        s"Failed to update player_id: ${record.player_id}"
    }
  }

  def main(args: Array[String]) {
    if (args.length < 1) {
      System.err.println(
        """Usage: StreamPlayerStats <brokers>
          |  <brokers> is a list of one or more Kafka brokers
        """.stripMargin)
      System.exit(1)
    }

    val Array(brokers) = args

    val sparkConf = new SparkConf().setAppName("StreamPlayerStats")
    val ssc = new StreamingContext(sparkConf, Seconds(2))

    val topicsSet = Set("pengyue_player")

    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> brokers,
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> "pengyue_player_consumer_group",
      "auto.offset.reset" -> "earliest",
      "enable.auto.commit" -> (false: java.lang.Boolean)
    )

    val stream = KafkaUtils.createDirectStream[String, String](
      ssc,
      PreferConsistent,
      Subscribe[String, String](topicsSet, kafkaParams)
    )

    val records = stream.map(_.value)

    // Parse the JSON into PlayerRecord
    val playerRecords = records.map(rec => mapper.readValue(rec, classOf[PlayerRecord]))

    // Update the cumulative stats for each player
    val processed = playerRecords.map(updatePlayerStats)

    processed.print()

    ssc.start()
    ssc.awaitTermination()
  }
}
