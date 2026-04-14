# 1) Employee Attrition + Salary Prediction
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, lit
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml import Pipeline
import matplotlib.pyplot as plt

spark = SparkSession.builder.appName("Employee_Attrition_Salary").getOrCreate()

# Change this HDFS path
input_path = "hdfs://localhost:9000/user/studentregno/lab10/employee_attrition.csv"

df = spark.read.csv(input_path, header=True, inferSchema=True)

print("Schema:")
df.printSchema()

print("Sample Data:")
df.show(5)

# ----------------------------
# Basic preprocessing
# ----------------------------
# Adjust these column names if your dataset uses different names
label_attrition = "Attrition"     # expected values like Yes/No or 1/0
salary_col = "Salary"

# Convert attrition to numeric if needed
if dict(df.dtypes).get(label_attrition) == "string":
    df = df.withColumn("attrition_label", when(col(label_attrition) == "Yes", 1).otherwise(0))
else:
    df = df.withColumn("attrition_label", col(label_attrition).cast("double"))

# Example categorical columns
categorical_cols = []
for c in ["Department", "JobRole", "Gender", "MaritalStatus"]:
    if c in df.columns:
        categorical_cols.append(c)

numeric_cols = []
for c in ["Age", "MonthlyIncome", "YearsAtCompany", "JobSatisfaction", "WorkLifeBalance", "PerformanceRating"]:
    if c in df.columns:
        numeric_cols.append(c)

# EDA
print("Attrition count:")
df.groupBy("attrition_label").count().show()

if "Department" in df.columns:
    print("Attrition by Department:")
    df.groupBy("Department").agg(avg("attrition_label").alias("attrition_rate")).show()

if "Age" in df.columns:
    print("Average age:")
    df.select(avg("Age")).show()

# Fill missing numeric values
for c in numeric_cols:
    df = df.na.fill({c: 0})

# ----------------------------
# Classification: Attrition
# ----------------------------
stages = []

indexed_cols = []
encoded_cols = []

for c in categorical_cols:
    idx_col = c + "_idx"
    oh_col = c + "_oh"
    stages.append(StringIndexer(inputCol=c, outputCol=idx_col, handleInvalid="keep"))
    stages.append(OneHotEncoder(inputCols=[idx_col], outputCols=[oh_col]))
    indexed_cols.append(idx_col)
    encoded_cols.append(oh_col)

feature_cols = numeric_cols + encoded_cols
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="keep")
stages.append(assembler)

pipeline = Pipeline(stages=stages)
model_preprocess = pipeline.fit(df)
data = model_preprocess.transform(df)

train_df, test_df = data.randomSplit([0.8, 0.2], seed=42)

clf = LogisticRegression(featuresCol="features", labelCol="attrition_label")
clf_model = clf.fit(train_df)
clf_pred = clf_model.transform(test_df)

clf_eval = BinaryClassificationEvaluator(labelCol="attrition_label", rawPredictionCol="rawPrediction")
auc = clf_eval.evaluate(clf_pred)

print("Attrition Classification AUC =", auc)

# ----------------------------
# Regression: Salary Prediction
# ----------------------------
# Use same features, but train only if salary column exists
if salary_col in df.columns:
    salary_data = data.withColumn("salary_label", col(salary_col).cast("double"))
    train_s, test_s = salary_data.randomSplit([0.8, 0.2], seed=42)

    reg = LinearRegression(featuresCol="features", labelCol="salary_label")
    reg_model = reg.fit(train_s)
    reg_pred = reg_model.transform(test_s)

    reg_eval = RegressionEvaluator(labelCol="salary_label", predictionCol="prediction", metricName="rmse")
    rmse = reg_eval.evaluate(reg_pred)

    print("Salary Regression RMSE =", rmse)

    # ----------------------------
    # Visualization
    # ----------------------------
    reg_pd = reg_pred.select("salary_label", "prediction").toPandas()
    clf_pd = clf_pred.select("attrition_label", "prediction").toPandas()

    plt.figure(figsize=(7, 5))
    plt.scatter(reg_pd["salary_label"], reg_pd["prediction"])
    plt.xlabel("Actual Salary")
    plt.ylabel("Predicted Salary")
    plt.title("Actual vs Predicted Salary")
    plt.show()

    plt.figure(figsize=(6, 4))
    plt.hist([clf_pd["attrition_label"][clf_pd["prediction"] == 0],
              clf_pd["attrition_label"][clf_pd["prediction"] == 1]],
             bins=2, label=["Pred 0", "Pred 1"])
    plt.xlabel("Actual Attrition")
    plt.ylabel("Count")
    plt.title("Attrition Prediction")
    plt.legend()
    plt.show()

# ----------------------------
# Save model to HDFS
# ----------------------------
clf_model.save("hdfs://localhost:9000/user/studentregno/lab10/attrition_model")

spark.stop()
```


# 2) Employee Promotion Prediction
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml import Pipeline
import matplotlib.pyplot as plt

spark = SparkSession.builder.appName("Employee_Promotion").getOrCreate()

# Change this HDFS path
input_path = "hdfs://localhost:9000/user/studentregno/lab10/employee_promotion.csv"

df = spark.read.csv(input_path, header=True, inferSchema=True)

print("Schema:")
df.printSchema()

print("Sample Data:")
df.show(5)

# ----------------------------
# Preprocessing
# ----------------------------
# Adjust column name if needed
label_col = "Promotion"

if dict(df.dtypes).get(label_col) == "string":
    df = df.withColumn("promotion_label", when(col(label_col) == "Yes", 1).otherwise(0))
else:
    df = df.withColumn("promotion_label", col(label_col).cast("double"))

categorical_cols = []
for c in ["Department", "Education", "Gender", "JobRole", "TrainingLevel"]:
    if c in df.columns:
        categorical_cols.append(c)

numeric_cols = []
for c in ["Age", "Experience", "Salary", "PerformanceRating", "PreviousPromotion", "TrainingScore"]:
    if c in df.columns:
        numeric_cols.append(c)

for c in numeric_cols:
    df = df.na.fill({c: 0})

# EDA
print("Promotion count:")
df.groupBy("promotion_label").count().show()

if "Department" in df.columns:
    print("Promotion rate by Department:")
    df.groupBy("Department").agg(avg("promotion_label").alias("promotion_rate")).show()

if "PerformanceRating" in df.columns:
    print("Average Performance Rating:")
    df.select(avg("PerformanceRating")).show()

# ----------------------------
# Feature pipeline
# ----------------------------
stages = []
encoded_cols = []

for c in categorical_cols:
    idx_col = c + "_idx"
    oh_col = c + "_oh"
    stages.append(StringIndexer(inputCol=c, outputCol=idx_col, handleInvalid="keep"))
    stages.append(OneHotEncoder(inputCols=[idx_col], outputCols=[oh_col]))
    encoded_cols.append(oh_col)

assembler = VectorAssembler(
    inputCols=numeric_cols + encoded_cols,
    outputCol="features",
    handleInvalid="keep"
)
stages.append(assembler)

pipeline = Pipeline(stages=stages)
prep_model = pipeline.fit(df)
data = prep_model.transform(df)

train_df, test_df = data.randomSplit([0.8, 0.2], seed=42)

# ----------------------------
# Classification model
# ----------------------------
lr = LogisticRegression(featuresCol="features", labelCol="promotion_label")
model = lr.fit(train_df)
pred = model.transform(test_df)

evaluator = BinaryClassificationEvaluator(labelCol="promotion_label", rawPredictionCol="rawPrediction")
auc = evaluator.evaluate(pred)

print("Promotion Prediction AUC =", auc)

# ----------------------------
# Visualization
# ----------------------------
pred_pd = pred.select("promotion_label", "prediction").toPandas()

plt.figure(figsize=(6, 4))
plt.hist([pred_pd["promotion_label"][pred_pd["prediction"] == 0],
          pred_pd["promotion_label"][pred_pd["prediction"] == 1]],
         bins=2, label=["Pred 0", "Pred 1"])
plt.xlabel("Actual Promotion")
plt.ylabel("Count")
plt.title("Promotion Prediction Result")
plt.legend()
plt.show()

# ----------------------------
# Save model and load it again
# ----------------------------
model_path = "hdfs://localhost:9000/user/studentregno/lab10/promotion_model"
model.save(model_path)

from pyspark.ml.classification import LogisticRegressionModel
loaded_model = LogisticRegressionModel.load(model_path)

future_predictions = loaded_model.transform(test_df)
future_predictions.select("features", "probability", "prediction").show(5, truncate=False)

spark.stop()
```
