# 1) Word Count using RDDs — spark_word_count.py
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WordCount").getOrCreate()
sc = spark.sparkContext

input_path = "hdfs:///user/yourname/sample.txt"
output_path = "hdfs:///user/yourname/wordcount आउट"  # change to a fresh HDFS folder

lines = sc.textFile(input_path)

words = lines.flatMap(lambda line: line.split())

word_pairs = words.map(lambda word: (word.lower(), 1))

word_counts = word_pairs.reduceByKey(lambda a, b: a + b)

for word, count in word_counts.collect():
    print(word, count)

word_counts.map(lambda x: f"{x[0]},{x[1]}").saveAsTextFile(output_path)

spark.stop()
```

# 2) Server Log Analysis using RDDs — spark_log_analysis.py

```python
import re
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("LogAnalysis").getOrCreate()
sc = spark.sparkContext

input_path = "hdfs:///user/yourname/server.log"
output_status = "hdfs:///user/yourname/log_status_counts"
output_ips = "hdfs:///user/yourname/log_ip_counts"
output_errors = "hdfs:///user/yourname/log_error_lines"

logs = sc.textFile(input_path)

pattern = re.compile(r'^(\S+)\s+-\s+-\s+\[[^\]]+\]\s+"[^"]+"\s+(\d{3})\s+(\d+)')

def parse_line(line):
    m = pattern.match(line)
    if m:
        ip = m.group(1)
        status = int(m.group(2))
        size = int(m.group(3))
        return (ip, status, size, line)
    return None

parsed = logs.map(parse_line).filter(lambda x: x is not None)

# Count HTTP status codes
status_counts = parsed.map(lambda x: (x[1], 1)).reduceByKey(lambda a, b: a + b)

# Count IP occurrences
ip_counts = parsed.map(lambda x: (x[0], 1)).reduceByKey(lambda a, b: a + b)

# Filter error logs (4xx and 5xx)
error_logs = parsed.filter(lambda x: 400 <= x[1] < 600)
error_count = error_logs.count()

print("Status code counts:")
for row in status_counts.collect():
    print(row)

print("Most common IPs:")
for row in ip_counts.takeOrdered(5, key=lambda x: -x[1]):
    print(row)

print("Error log count:", error_count)

status_counts.map(lambda x: f"{x[0]},{x[1]}").saveAsTextFile(output_status)
ip_counts.map(lambda x: f"{x[0]},{x[1]}").saveAsTextFile(output_ips)
error_logs.map(lambda x: x[3]).saveAsTextFile(output_errors)

spark.stop()
```

# 3) JSON Processing using DataFrame — spark_json_processing.py
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("JSONProcessing").getOrCreate()

input_path = "hdfs:///user/yourname/sample.json"
output_path = "hdfs:///user/yourname/processed_json"

df = spark.read.json(input_path)

# Show selected fields
df.select("name", "age", "city").show()

# Filter age > 30
df.filter(col("age") > 30).show()

# Group by city and count
city_counts = df.groupBy("city").count()
city_counts.show()

# Save processed result
city_counts.write.mode("overwrite").json(output_path)

spark.stop()
```

# 4) Sales Dataset Processing using DataFrame — spark_sales_processing.py
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, desc

spark = SparkSession.builder.appName("SalesProcessing").getOrCreate()

input_path = "hdfs:///user/yourname/sales.csv"
output_path = "hdfs:///user/yourname/sales_output_csv"

df = spark.read.csv(input_path, header=True, inferSchema=True)

# Add Revenue column
df = df.withColumn("Revenue", col("Price") * col("Quantity"))

# Total revenue per product
product_revenue = df.groupBy("Product").agg(_sum("Revenue").alias("TotalRevenue"))
product_revenue.show()

# Highest-selling product by revenue
highest_product = product_revenue.orderBy(desc("TotalRevenue")).first()
print("Highest-selling product:", highest_product)

# Filter transactions above $500
above_500 = df.filter(col("Revenue") > 500)
above_500.show()

# Group by category and total revenue
category_revenue = df.groupBy("Category").agg(_sum("Revenue").alias("TotalRevenue"))
category_revenue.show()

# Save processed data
df.write.mode("overwrite").csv(output_path, header=True)

spark.stop()
```



# run using
spark-submit spark_word_count.py
spark-submit spark_log_analysis.py
spark-submit spark_json_processing.py
spark-submit spark_sales_processing.py