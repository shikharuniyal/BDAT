# Week-10 SparkSQL Exercises Solution

## 1) Employee Analytics (employee_extended.csv)

### a) Load data from HDFS
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("EmployeeAnalytics").getOrCreate()

df = spark.read.csv("hdfs://localhost:9000/user/studentregno/lab10/employee_extended.csv",
                    header=True, inferSchema=True)
```

### b) Create SparkSQL view
```python
df.createOrReplaceTempView("employees")
```

### c) Highest salaried employee in each department
```python
spark.sql("""
SELECT *
FROM (
    SELECT *, RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk
    FROM employees
) t
WHERE rnk = 1
""").show()
```

### d) Gender-wise salary analysis
```python
spark.sql("""
SELECT gender, AVG(salary) AS avg_salary,
       MAX(salary) AS max_salary,
       MIN(salary) AS min_salary
FROM employees
GROUP BY gender
""").show()
```

### e) Save results to HDFS
```python
result = spark.sql("""
SELECT dept_id, AVG(salary) AS avg_salary
FROM employees
GROUP BY dept_id
""")

result.write.mode("overwrite").csv(
"hdfs://localhost:9000/user/studentregno/lab10/employee_output",
header=True)
```

---

## 2) Sales Data Analysis (sales_data.csv)

### a) Load data
```python
sales_df = spark.read.csv(
"hdfs://localhost:9000/user/studentregno/lab10/sales_data.csv",
header=True, inferSchema=True)

sales_df.createOrReplaceTempView("sales")
```

### b) Monthly total sales
```python
spark.sql("""
SELECT month, SUM(amount) AS total_sales
FROM sales
GROUP BY month
ORDER BY month
""").show()
```

### c) Top 5 customers
```python
spark.sql("""
SELECT customer_id, SUM(amount) AS total_spent
FROM sales
GROUP BY customer_id
ORDER BY total_spent DESC
LIMIT 5
""").show()
```

### d) Average revenue per product
```python
spark.sql("""
SELECT product, AVG(amount) AS avg_revenue
FROM sales
GROUP BY product
""").show()
```

---

## 3) Department Insights

### a) Join employee with department
```python
spark.sql("""
SELECT e.name, d.dept_name
FROM employees e
JOIN departments d
ON e.dept_id = d.dept_id
""").show()
```

### b) Count employees per department
```python
spark.sql("""
SELECT dept_id, COUNT(*) AS emp_count
FROM employees
GROUP BY dept_id
""").show()
```

### c) Departments with avg salary > 60000
```python
spark.sql("""
SELECT dept_id, AVG(salary) AS avg_salary
FROM employees
GROUP BY dept_id
HAVING avg_salary > 60000
""").show()
```

---

## Run Command
```bash
spark-submit your_script.py
```

