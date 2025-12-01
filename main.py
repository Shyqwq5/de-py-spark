from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pathlib
from utils import get_project_root
import requests
# Create a SparkSession
spark = SparkSession.builder \
    .appName("PY-SPARK") \
    .getOrCreate()

print("✅ SparkSession created!")


url = "https://raw.githubusercontent.com/allisonhorst/palmerpenguins/master/inst/extdata/penguins.csv"
file_name = 'penguins.csv'
ROOT = get_project_root(0)
file_path = ROOT/'data'/file_name

if not file_path.exists():
    response = requests.get(url)
    with open(file_path, "wb") as f:
        f.write(response.content)

df = spark.read.csv(str(file_path),header=True, inferSchema=True)
df.printSchema()
df.show(5)

# Count the number of rows in the dataset.
# Get a distinct list of penguin species.
# Calculate the average flipper length for all penguins.
# Hint: You’ll want methods like .count(), .select(), .distinct(), and .agg().

number_of_rows = df.count()
print(f'There are {number_of_rows} rows')
penguin_species = df.select(df.species).distinct().show()
replaced_df = df.na.replace('NA', '0',"flipper_length_mm")
replaced_df.withColumn("flipper_length_mm",replaced_df.flipper_length_mm.cast('int'))
replaced_df.agg({"flipper_length_mm":"avg"}).show()



spark.stop()



