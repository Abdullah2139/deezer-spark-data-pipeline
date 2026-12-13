import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import explode, col, to_date, coalesce
from datetime import datetime
from awsglue.dynamicframe import DynamicFrame
  
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

s3_path = "s3://spotify-spark-etl-project/raw_data/to_processed/"
source_dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [s3_path]},
    format="json"
)
deezer_df = source_dyf.toDF()

def process_album(df):
    df_album = df.withColumn("data", explode(col("data"))).select(
        col("data.album.id").alias("album_id"),
        col("data.album.title").alias("album_title"),
        col("data.album.cover").alias("album_cover"),
        col("data.album.tracklist").alias("album_tracklist"))
    return df_album

def process_artist(df):
    df_artist = df.withColumn("data", explode(col("data"))).select(
        col("data.artist.id").alias("artist_id"),
        col("data.artist.name").alias("artist_name"),
        col("data.artist.link").alias("url"),
        col("data.artist.tracklist").alias("artist_tracklist"))
    return df_artist

def process_song(df):
    df_song = df.withColumn("data", explode(col("data"))).select(
        coalesce(col("data.id.*")).cast("long").alias("song_id"),
        col("data.title").alias("title"),
        col("data.link").alias("url"),
        col("data.duration").alias("duration_s"),
        col("data.rank").alias("rank"),
        col("data.position").alias("position"),
        col("data.album.id").alias("album_id"),
        col("data.artist.id").alias("artist_id"))
    return df_song

album_df = process_album(deezer_df)
artist_df = process_artist(deezer_df)
song_df = process_song(deezer_df)

def write_to_s3(df, path_suffix, format_type="csv"):
    dynamic_frame = DynamicFrame.fromDF(df, glueContext, "dynamic_frame")
    
    glueContext.write_dynamic_frame.from_options(
        frame = dynamic_frame,
        connection_type = "s3",
        connection_options = {"path": f"s3://spotify-spark-etl-project/transformed_data/{path_suffix}/"},
        format = format_type
    )

write_to_s3(album_df, "album_data/album_transformed_{}".format(datetime.now().strftime("%Y-%m-%d")), "csv")
write_to_s3(artist_df, "artist_data/artist_transformed_{}".format(datetime.now().strftime("%Y-%m-%d")), "csv")
write_to_s3(song_df, "song_data/song_transformed_{}".format(datetime.now().strftime("%Y-%m-%d")), "csv")

job.commit()