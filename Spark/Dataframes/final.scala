// Code By James Faloon this is the code that was used for final exam 


import org.apache.spark.sql.types._

// get the data dir 
// Get the home directory of the user for the exam it will be /home/hadoopuser
val homeDir = System.getProperty("user.home")

val dataDir = "file://" + homeDir + "/BigDataFinalExam/data/"
val productsFile = "publicationa.csv"



val productSchema = StructType(Array(
  StructField("id", StringType),
  StructField("genre", StringType),
  StructField("year", IntegerType),
  StructField("cost", IntegerType),
  StructField("price", DoubleType)
))

val products = spark.read.option("header", true).schema(productSchema).csv(dataDir + productsFile)


products.show()


// SQL needs the data frame registered as a view first
products.createOrReplaceTempView("products")

// max price per year
spark.sql("""
  SELECT year, MAX(price) AS max_price
  FROM products
  GROUP BY year
  ORDER BY year
""").show()
