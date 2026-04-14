# Week-7 HBase Exercises Solution

## 1) Students, Employees, Orders

### a) Create tables
```sh
create 'students', 'personal', 'academic'
create 'employees', 'details', 'salary'
create 'orders', 'customer', 'items', 'payment'
```

### b) Describe all tables
```sh
describe 'students'
describe 'employees'
describe 'orders'
```

### c) Delete the table `orders` and recreate it
```sh
disable 'orders'
drop 'orders'
create 'orders', 'customer', 'items', 'payment'
```

### d) Insert data into each table
```sh
put 'students', 'S1', 'personal:name', 'Alice'
put 'students', 'S1', 'personal:age', '22'
put 'students', 'S1', 'academic:marks', '88'
put 'students', 'S1', 'academic:grade', 'A'
```

### e) Retrieve only Name and Marks of all students
```sh
scan 'students', { COLUMNS => ['personal:name', 'academic:marks'] }
```

### f) Find employees whose basic pay is greater than 55000
```sh
scan 'employees', { FILTER => "SingleColumnValueFilter('salary', 'basic_pay', >, 'binary:55000')" }
```

### g) Display only the top 3 orders sorted by OrderID
```sh
scan 'orders', { LIMIT => 3 }
```

### h) Find students who scored more than 80 marks
```sh
scan 'students', { FILTER => "SingleColumnValueFilter('academic', 'marks', >, 'binary:80')" }
```

### i) Find employees who belong to the IT department
```sh
scan 'employees', { FILTER => "SingleColumnValueFilter('details', 'department', =, 'binary:IT')" }
```

### j) Retrieve all orders where payment mode is Credit Card
```sh
scan 'orders', { FILTER => "SingleColumnValueFilter('payment', 'mode', =, 'binary:Credit Card')" }
```

### k) Count total number of rows in employees
```sh
count 'employees'
```

### l) Display the oldest student using a scan filter
```sh
scan 'students', { COLUMNS => ['personal:name', 'personal:age'], LIMIT => 1, SORTBY => 'personal:age' }
```

## 2) Library Table

### a) Create table
```sh
create 'library', 'book_info', 'availability'
```

### b) Insert data
```sh
put 'library', 'B001', 'book_info:title', 'Data Science Basics'
put 'library', 'B001', 'book_info:author', 'John Smith'
put 'library', 'B001', 'book_info:genre', 'Technology'
put 'library', 'B001', 'availability:status', 'Available'
put 'library', 'B001', 'availability:borrower', '-'

```

### c) Retrieve all details of book B002
```sh
get 'library', 'B002'
```

### d) Find all books that are Available
```sh
scan 'library', { FILTER => "SingleColumnValueFilter('availability', 'status', =, 'binary:Available')" }
```

### e) Update status of B003 to Borrowed and borrower as Michael
```sh
put 'library', 'B003', 'availability:status', 'Borrowed'
put 'library', 'B003', 'availability:borrower', 'Michael'
```

### f) Count the number of books in the library
```sh
count 'library'
```

## 3) Transactions Table

### a) Create table
```sh
create 'transactions', 'customer_info', 'transaction_details'
```

### b) Insert data
```sh
put 'transactions', 'T001', 'customer_info:name', 'Alice'
put 'transactions', 'T001', 'customer_info:email', 'alice@gmail.com'
put 'transactions', 'T001', 'transaction_details:amount', '2500'
put 'transactions', 'T001', 'transaction_details:mode', 'UPI'
put 'transactions', 'T001', 'transaction_details:date', '2025-03-01'

put 'transactions', 'T002', 'customer_info:name', 'Bob'
put 'transactions', 'T002', 'customer_info:email', 'bob@gmail.com'
put 'transactions', 'T002', 'transaction_details:amount', '4200'
put 'transactions', 'T002', 'transaction_details:mode', 'Credit Card'
put 'transactions', 'T002', 'transaction_details:date', '2025-03-02'

put 'transactions', 'T003', 'customer_info:name', 'Charlie'
put 'transactions', 'T003', 'customer_info:email', 'charlie@gmail.com'
put 'transactions', 'T003', 'transaction_details:amount', '1800'
put 'transactions', 'T003', 'transaction_details:mode', 'Cash'
put 'transactions', 'T003', 'transaction_details:date', '2025-03-03'
```

### c) Retrieve all transactions where amount is greater than 3000
```sh
scan 'transactions', { FILTER => "SingleColumnValueFilter('transaction_details', 'amount', >, 'binary:3000')" }
```

### d) Find all transactions made using Credit Card
```sh
scan 'transactions', { FILTER => "SingleColumnValueFilter('transaction_details', 'mode', =, 'binary:Credit Card')" }
```

### e) Retrieve only customer names and transaction amounts
```sh
scan 'transactions', { COLUMNS => ['customer_info:name', 'transaction_details:amount'] }
```

### f) Delete transaction T002
```sh
d