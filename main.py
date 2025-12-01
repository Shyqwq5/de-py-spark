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
df.select(df.species).distinct().show()
# replaced_df = df.na.replace('NA', 'Null',"flipper_length_mm")
df = df.withColumn("flipper_length_mm",df.flipper_length_mm.try_cast('int'))
df.agg({"flipper_length_mm":"avg"}).show()
df = df.withColumn("body_mass_g",df.body_mass_g.try_cast('int'))

df.createOrReplaceTempView("penguins")
spark.sql("SELECT species, round(avg(body_mass_g),2) as avg_body_mass_g FROM penguins GROUP BY species;").show()


df_filtered = df.filter((df.sex.isNull() ) |(df.body_mass_g.isNull()))
df_filtered.show()
print(df_filtered.count())



df = df.withColumn("flipper_length_mm",df.flipper_length_mm.try_cast('double'))
df = df.withColumn("bill_depth_mm",df.bill_depth_mm.try_cast('double'))
df = df.withColumn("bill_length_mm",df.bill_length_mm.try_cast('double'))
df = df.withColumn("body_mass_g",df.body_mass_g.try_cast('double'))
df.show(5)
df = df.na.drop()
df.show(5)



def get_species(species:str):
    return df.filter(df.species == species)



df = df.withColumn("bill_ratio",F.round(F.col('flipper_length_mm')/F.col('bill_depth_mm'),2))
df.groupBy(df.species).agg(F.avg(df.body_mass_g),F.avg(df.flipper_length_mm)).orderBy([2, 3], ascending=[False, False]).show()

df.groupBy('island').agg(F.count('*')).show()

spark.stop()



