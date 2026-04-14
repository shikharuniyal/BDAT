# Week-4 Hadoop MapReduce Exercises Solution (Python - Hadoop Streaming)

## 1) Reduce-Side Join (Students + Courses)

### students.txt
```text
1,Alice,C101
2,Bob,C102
3,Charlie,C101
```

### courses.txt
```text
C101,DataScience,Sem1
C102,AI,Sem2
```

### Mapper (join_mapper.py)
```python
import sys

for line in sys.stdin:
    parts = line.strip().split(',')

    if len(parts) == 3:
        if parts[0].startswith('C'):
            # course
            print(f"{parts[0]}\tC|{parts[1]}|{parts[2]}")
        else:
            # student
            print(f"{parts[2]}\tS|{parts[0]}|{parts[1]}")
```

### Reducer (join_reducer.py)
```python
import sys
from collections import defaultdict

current_key = None
students = []
course = None

for line in sys.stdin:
    key, value = line.strip().split('\t')

    if key != current_key:
        if current_key and course:
            for s in students:
                print(f"{s},{course}")
        current_key = key
        students = []
        course = None

    tag, *data = value.split('|')

    if tag == 'S':
        students.append(f"{data[0]},{data[1]}")
    else:
        course = f"{data[0]},{data[1]}"

if current_key and course:
    for s in students:
        print(f"{s},{course}")
```

---

## 2) Word Count with Stop Words Filtering

### Mapper (wc_mapper.py)
```python
import sys

stopwords = {'is', 'the', 'and'}

for line in sys.stdin:
    words = line.lower().strip().split()
    for word in words:
        if word not in stopwords:
            print(f"{word}\t1")
```

### Reducer (wc_reducer.py)
```python
import sys

current_word = None
count = 0

for line in sys.stdin:
    word, val = line.strip().split('\t')
    val = int(val)

    if word == current_word:
        count += val
    else:
        if current_word:
            print(f"{current_word}\t{count}")
        current_word = word
        count = val

if current_word:
    print(f"{current_word}\t{count}")
```

---

## 3) Inverted Index

### Mapper (index_mapper.py)
```python
import sys

for line in sys.stdin:
    parts = line.strip().split(' ', 1)
    doc = parts[0]
    words = parts[1].lower().split()

    for word in words:
        print(f"{word}\t{doc}")
```

### Reducer (index_reducer.py)
```python
import sys

current_word = None
docs = set()

for line in sys.stdin:
    word, doc = line.strip().split('\t')

    if word == current_word:
        docs.add(doc)
    else:
        if current_word:
            print(f"{current_word}\t{','.join(docs)}")
        current_word = word
        docs = {doc}

if current_word:
    print(f"{current_word}\t{','.join(docs)}")
```

---

## Run Commands (Hadoop Streaming)
```sh
hadoop jar /usr/lib/hadoop-mapreduce/hadoop-streaming.jar \
-input /user/input \
-output /user/output \
-mapper "python3 wc_mapper.py" \
-reducer "python3 wc_reducer.py"
```

