# Week-5 Pig (MapReduce Mode) Exercises Solution

## Start Pig in MapReduce mode
```sh
pig -x mapreduce
```

---

## 1) Create sales dataset and display first 10 records

### Sample data (sales.csv)
```text
1,Laptop,Electronics,8000
2,Phone,Electronics,6000
3,Mouse,Accessories,500
4,Keyboard,Accessories,1500
5,TV,Electronics,20000
6,Chair,Furniture,7000
7,Table,Furniture,9000
```

### Load and display
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

LIMITED = LIMIT sales 10;
DUMP LIMITED;
```

---

## 2) Filter products where amount > 5000
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

filtered = FILTER sales BY amount > 5000;
DUMP filtered;
```

---

## 3) Sort products by amount (descending)
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

sorted = ORDER sales BY amount DESC;
DUMP sorted;
```

---

## 4) Group by category and find total sales
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

grouped = GROUP sales BY category;

result = FOREACH grouped GENERATE group AS category,
SUM(sales.amount) AS total_sales;

DUMP result;
```

---

## 5) Join sales and customer datasets

### Sample customer data (customers.csv)
```text
1,Alice,New York
2,Bob,Los Angeles
3,Charlie,Chicago
```

### Pig code
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

customers = LOAD 'customers.csv' USING PigStorage(',')
AS (order_id:int, customer_name:chararray, city:chararray);

joined = JOIN sales BY order_id, customers BY order_id;

DUMP joined;
```

---

## 6) Top 3 most expensive products
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

sorted = ORDER sales BY amount DESC;
top3 = LIMIT sorted 3;

DUMP top3;
```

---

## 7) Store filtered transactions (amount > 5000) in HDFS
```pig
sales = LOAD 'sales.csv' USING PigStorage(',')
AS (order_id:int, product:chararray, category:chararray, amount:int);

filtered = FILTER sales BY amount > 5000;

STORE filtered INTO '/user/studentregno/week5_output/high_value'
USING PigStorage(',');
```

