// Code By James Faloon this is the code that was used for final exam 


import org.apache.spark.sql.types._

// get the data dir 
// Get the home directory of the user for the exam it will be /home/hadoopuser
val homeDir = System.getProperty("user.home")

val dataDir = "file://" + homeDir + "/BigDataFinalExam/data/"
val productsFile = "Invnetory_A.csv"



val productSchema = StructType(Array(
  StructField("id", StringType),
  StructField("genre", StringType),
  StructField("year", IntegerType),
  StructField("cost", IntegerType),
  StructField("price", DoubleType)
))

val products = spark.read.option("header", true).schema(productSchema).csv(dataDir + productsFile)


products.show()


products.createOrReplaceTempView("products")

// min price per year
spark.sql("""
  SELECT year, genre, MIN(price) AS min_price
  FROM products
  GROUP BY year, genre
  ORDER BY year, genre
""").show()



