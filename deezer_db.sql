CREATE DATABASE deezer_db;

CREATE OR REPLACE FILE FORMAT deezerformat
    TYPE = CSV
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('NULL', 'null')
    EMPTY_FIELD_AS_NULL = TRUE;

CREATE OR REPLACE STORAGE INTEGRATION s3_init
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = S3
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::***:role/snowflake-s3-init'
  STORAGE_ALLOWED_LOCATIONS = ('s3://spotify-spark-etl-project')
  COMMENT = 'Creating connection to S3';

DESC INTEGRATION s3_init;

CREATE OR REPLACE STAGE deezerstage
    URL = 's3://spotify-spark-etl-project/transformed_data'
    STORAGE_INTEGRATION = s3_init
    FILE_FORMAT = deezerformat;

LIST @deezerstage;

CREATE OR REPLACE TABLE tbl_album(
    album_id INT,
    album_title STRING,
    album_cover STRING,
    album_traclist STRING
);

CREATE OR REPLACE TABLE tbl_song(
    song_id INT,
    title STRING,
    url STRING,
    durstion_s INT,
    rank INT,
    position INT,
    album_id INT,
    artist_id INT
);

CREATE OR REPLACE TABLE tbl_artist(
    artist_id INT,
    artist_name STRING,
    url STRING,
    artist_traclist STRING
);

COPY INTO tbl_album
FROM @deezerstage/album_data/album_transformed_2026-12-11/
FILE_FORMAT = deezerformat;

SELECT * FROM tbl_artist;

COPY INTO tbl_song
FROM @deezerstage/song_data/song_transformed_2026-12-11/
FILE_FORMAT = deezerformat;

COPY INTO tbl_artist
FROM @deezerstage/artist_data/artist_transformed_2026-12-11/
FILE_FORMAT = deezerformat;

CREATE OR REPLACE PIPE tbl_album_pipe
auto_ingest = TRUE
AS
COPY INTO tbl_album
FROM @deezerstage/album_data/;

CREATE OR REPLACE PIPE tbl_artist_pipe
auto_ingest = TRUE
AS
COPY INTO tbl_artist
FROM @deezerstage/artist_data/;

CREATE OR REPLACE PIPE tbl_song_pipe
auto_ingest = TRUE
AS
COPY INTO tbl_song
FROM @deezerstage/song_data/;

DESC PIPE tbl_album_pipe;
DESC PIPE tbl_artist_pipe;
DESC PIPE tbl_song_pipe;

SELECT count(*) FROM tbl_album;
