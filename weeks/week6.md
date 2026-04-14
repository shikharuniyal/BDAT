# Week-6 Hive Exercises Solution

## 1) Web Server Logs Analysis (`weblogs.csv`)

### Dataset columns
```text
log_id, ip_address, url, status_code, response_time, log_date
```

### a) Create a Hive table for log data and load data from HDFS
```sql
CREATE DATABASE IF NOT EXISTS week6;
USE week6;

CREATE EXTERNAL TABLE IF NOT EXISTS weblogs (
    log_id INT,
    ip_address STRING,
    url STRING,
    status_code INT,
    response_time STRING,
    log_date STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/studentregno/week6/weblogs';
```

If your CSV has a header row, load it into HDFS after removing the header or use a separate staging file.

```sql
LOAD DATA INPATH '/user/studentregno/week6_input/weblogs.csv' INTO TABLE weblogs;
```

### b) Find the most visited URLs
```sql
SELECT url, COUNT(*) AS visits
FROM weblogs
GROUP BY url
ORDER BY visits DESC;
```

### c) Detect peak traffic hours
```sql
SELECT SUBSTR(log_date, 12, 2) AS hour, COUNT(*) AS traffic_count
FROM weblogs
GROUP BY SUBSTR(log_date, 12, 2)
ORDER BY traffic_count DESC;
```

### d) Find 404 errors
```sql
SELECT *
FROM weblogs
WHERE status_code = 404;
```

### e) Create a partitioned Hive table based on date and insert dynamically
```sql
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

CREATE TABLE IF NOT EXISTS weblogs_partitioned (
    log_id INT,
    ip_address STRING,
    url STRING,
    status_code INT,
    response_time STRING
)
PARTITIONED BY (log_date STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;
```

Dynamic insert:
```sql
INSERT OVERWRITE TABLE weblogs_partitioned PARTITION (log_date)
SELECT log_id, ip_address, url, status_code, response_time, log_date
FROM weblogs;
```

### f) Create a bucketed table by status code and retrieve 404 errors
```sql
CREATE TABLE IF NOT EXISTS weblogs_bucketed (
    log_id INT,
    ip_address STRING,
    url STRING,
    response_time STRING,
    log_date STRING
)
CLUSTERED BY (status_code) INTO 4 BUCKETS
STORED AS ORC;
```

Load data:
```sql
INSERT OVERWRITE TABLE weblogs_bucketed
SELECT log_id, ip_address, url, response_time, log_date
FROM weblogs;
```

Retrieve 404 errors from bucketed table:
```sql
SELECT *
FROM weblogs_bucketed
WHERE status_code = 404;
```

---

## 2) Movie Ratings Analysis (`movie_ratings.csv`)

### Dataset columns
```text
movie_id, title, genre, release_year, user_id, rating, timestamp
```

### a) Create a Hive table for movie data and load data from HDFS
```sql
CREATE TABLE IF NOT EXISTS movie_ratings (
    movie_id INT,
    title STRING,
    genre STRING,
    release_year INT,
    user_id INT,
    rating DOUBLE,
    timestamp STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;

LOAD DATA INPATH '/user/studentregno/week6_input/movie_ratings.csv' INTO TABLE movie_ratings;
```

### b) Find the top 5 highest rated movies
```sql
SELECT title, AVG(rating) AS avg_rating
FROM movie_ratings
GROUP BY title
ORDER BY avg_rating DESC
LIMIT 5;
```

### c) Find the most popular genre
```sql
SELECT genre, COUNT(*) AS total_ratings
FROM movie_ratings
GROUP BY genre
ORDER BY total_ratings DESC
LIMIT 1;
```

### d) Extract yearly trends
```sql
SELECT release_year, AVG(rating) AS avg_rating, COUNT(*) AS total_reviews
FROM movie_ratings
GROUP BY release_year
ORDER BY release_year;
```

### e) Create a partitioned table by genre and retrieve all Sci-Fi movies
```sql
CREATE TABLE IF NOT EXISTS movie_ratings_partitioned (
    movie_id INT,
    title STRING,
    release_year INT,
    user_id INT,
    rating DOUBLE,
    timestamp STRING
)
PARTITIONED BY (genre STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;
```

Dynamic insert:
```sql
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT OVERWRITE TABLE movie_ratings_partitioned PARTITION (genre)
SELECT movie_id, title, release_year, user_id, rating, timestamp, genre
FROM movie_ratings;
```

Retrieve Sci-Fi movies:
```sql
SELECT *
FROM movie_ratings_partitioned
WHERE genre = 'Sci-Fi';
```

### f) Create a bucketed table by release_year and retrieve ratings of movies released in 2019
```sql
CREATE TABLE IF NOT EXISTS movie_ratings_bucketed (
    movie_id INT,
    title STRING,
    genre STRING,
    user_id INT,
    rating DOUBLE,
    timestamp STRING
)
CLUSTERED BY (release_year) INTO 4 BUCKETS
STORED AS ORC;
```

Load data:
```sql
INSERT OVERWRITE TABLE movie_ratings_bucketed
SELECT movie_id, title, genre, user_id, rating, timestamp
FROM movie_ratings;
```

Retrieve 2019 movies:
```sql
SELECT *
FROM movie_ratings_bucketed
WHERE release_year = 2019;
```

---

## 3) Flight Data Analysis (`flight_data.csv`)

### Dataset columns
```text
flight_id, airline, flight_number, origin, destination, departure_date, departure_time, arrival_time, delay_minutes, status
```

### a) Create a Hive table for flight data and load data from HDFS
```sql
CREATE TABLE IF NOT EXISTS flight_data (
    flight_id INT,
    airline STRING,
    flight_number STRING,
    origin STRING,
    destination STRING,
    departure_date STRING,
    departure_time STRING,
    arrival_time STRING,
    delay_minutes INT,
    status STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;

LOAD DATA INPATH '/user/studentregno/week6_input/flight_data.csv' INTO TABLE flight_data;
```

### b) Find the airline with the most delays
```sql
SELECT airline, COUNT(*) AS delay_count
FROM flight_data
WHERE status = 'Delayed'
GROUP BY airline
ORDER BY delay_count DESC
LIMIT 1;
```

### c) Count the number of flights by status
```sql
SELECT status, COUNT(*) AS total_flights
FROM flight_data
GROUP BY status;
```

### d) Calculate the average delay per airline
```sql
SELECT airline, AVG(delay_minutes) AS avg_delay
FROM flight_data
GROUP BY airline
ORDER BY avg_delay DESC;
```

### e) Create a partitioned table by departure date and load data into partitions
```sql
CREATE TABLE IF NOT EXISTS flight_data_partitioned (
    flight_id INT,
    airline STRING,
    flight_number STRING,
    origin STRING,
    destination STRING,
    departure_time STRING,
    arrival_time STRING,
    delay_minutes INT,
    status STRING
)
PARTITIONED BY (departure_date STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;
```

Dynamic insert:
```sql
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT OVERWRITE TABLE flight_data_partitioned PARTITION (departure_date)
SELECT flight_id, airline, flight_number, origin, destination, departure_time, arrival_time, delay_minutes, status, departure_date
FROM flight_data;
```

### f) Create a bucketed table by airline and retrieve flights operated by Delta
```sql
CREATE TABLE IF NOT EXISTS flight_data_bucketed (
    flight_id INT,
    flight_number STRING,
    origin STRING,
    destination STRING,
    departure_date STRING,
    departure_time STRING,
    arrival_time STRING,
    delay_minutes INT,
    status STRING
)
CLUSTERED BY (airline) INTO 4 BUCKETS
STORED AS ORC;
```

Load data:
```sql
INSERT OVERWRITE TABLE flight_data_bucketed
SELECT flight_id, flight_number, origin, destination, departure_date, departure_time, arrival_time, delay_minutes, status
FROM flight_data;
```

Retrieve Delta flights:
```sql
SELECT *
FROM flight_data_bucketed
WHERE airline = 'Delta';
```

