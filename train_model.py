import csv

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("OccupancyTraining").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

sensors = ["temperature", "humidity", "light", "co2"]


def read_dataset(path):
    rows = []
    with open(path, encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        next(reader)  # Başlık satırını geç

        for row in reader:
            temperature, humidity, light, co2 = row[2:6]
            rows.append((
                float(temperature),
                float(humidity),
                float(light),
                float(co2),
                float(row[-1]),
            ))

    return spark.createDataFrame(rows, sensors + ["label"])


assembler = VectorAssembler(inputCols=sensors, outputCol="raw_features")
scaler = StandardScaler(
    inputCol="raw_features", outputCol="features", withMean=True, withStd=True
)
classifier = LogisticRegression(
    maxIter=50, regParam=0.01, standardization=False
)

pipeline = Pipeline(stages=[assembler, scaler, classifier])
model = pipeline.fit(read_dataset("data/datatraining.txt"))

evaluator = MulticlassClassificationEvaluator(
    metricName="fMeasureByLabel", metricLabel=1.0
)

for filename in ["datatest.txt", "datatest2.txt"]:
    predictions = model.transform(read_dataset(f"data/{filename}"))
    print(f"{filename} | Dolu sınıfı F1: {evaluator.evaluate(predictions):.2%}")

model.write().overwrite().save("models/occupancy")
print("Model kaydedildi: models/occupancy")

spark.stop()