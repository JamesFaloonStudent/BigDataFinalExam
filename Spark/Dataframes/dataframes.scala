// Code by James Faloon Dec 2026
// Template for and dataframe json based spark project make sure to clone this repository and use it as a template for the exam
// if you have to use a .json or .csv file for the long answer

// Run from the root of the repo:   spark-shell -i Spark/Dataframes/dataframes.scala
// Or inside an open spark-shell:   :load Spark/Dataframes/dataframes.scala
// The shell already creates `spark` and `sc` for you.

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import spark.implicits._


// ============================================================
// 1. PATHS  (change the file names for the exam)
// ============================================================

// Get the home directory of the user for the exam it will be /home/hadoopuser
val homeDir = System.getProperty("user.home")

val dataDir = "file://" + homeDir + "/BigDataFinalExam/data/"
val outputDir = "file://" + homeDir + "/BigDataFinalExam/output/"
// If the exam asks for HDFS use this instead
// val dataDir = "/finalexam/data/"

val salesLinesFile = "sales1.json"   // one JSON object per line
val salesArrayFile = "sales2.json"   // one big JSON array [ {...}, {...} ]
val productsFile = "products.txt"    // CSV with no header: id,name,price,quantity


// ============================================================
// 2. CREATE DATA FRAMES
// ============================================================

// JSON with one object per line (the default). na.drop("all") removes any completely empty rows
val sales = spark.read.json(dataDir + salesLinesFile).na.drop("all")

// JSON that spans multiple lines / is wrapped in [ ] NEEDS multiLine, otherwise you only get _corrupt_record
val salesMulti = spark.read.option("multiLine", true).json(dataDir + salesArrayFile)

// CSV / TXT with no header: give the schema yourself.
// id is a String so that it matches the Products array of strings in the JSON
val productSchema = StructType(Array(
  StructField("id", StringType),
  StructField("name", StringType),
  StructField("price", IntegerType),
  StructField("quantity", IntegerType)
))

val products = spark.read.schema(productSchema).csv(dataDir + productsFile)
// CSV with a header row:
// val df = spark.read.option("header", true).option("inferSchema", true).csv(dataDir + "file.csv")

sales.printSchema()
sales.show(false)
salesMulti.show(false)
products.printSchema()
products.show()


// ============================================================
// 3. DATA FRAME OPERATIONS  (no SQL)
// ============================================================

// select + filter
products.select("name", "price").filter(col("price") > 1000).show()

// add a calculated column
products.withColumn("stock_value", col("price") * col("quantity")).show()

// group by + aggregates
products.groupBy("name").agg(
  count("*").as("models"),
  sum("quantity").as("total_quantity"),
  min("price").as("min_price"),
  max("price").as("max_price"),
  round(avg("price"), 2).as("avg_price")
).orderBy(desc("max_price")).show()

// explode: one row per item in the array (invoice -> one row per product)
val saleItems = sales.withColumn("product_id", explode(col("Products"))).drop("Products")
saleItems.show()

// join the two data frames
val joined = saleItems.join(products, saleItems("product_id") === products("id"), "inner")
joined.select("Invoice_Num", "Invoice_Date", "product_id", "name", "price").show()


// ============================================================
// 4. SQL
// ============================================================

// A data frame must be registered as a view before SQL can use it
sales.createOrReplaceTempView("sales")
products.createOrReplaceTempView("products")

// WHERE
spark.sql("""
  SELECT Invoice_Num, Invoice_Date, Invoice_Amount
  FROM sales
  WHERE Invoice_Amount > 2000
""").show()

// GROUP BY with aggregates and HAVING
spark.sql("""
  SELECT name, COUNT(*) AS models, SUM(quantity) AS total_quantity, MAX(price) AS max_price
  FROM products
  GROUP BY name
  HAVING SUM(quantity) > 5
  ORDER BY total_quantity DESC
""").show()

// ORDER BY + LIMIT  (top 3 invoices)
spark.sql("""
  SELECT Invoice_Num, Invoice_Amount
  FROM sales
  ORDER BY Invoice_Amount DESC
  LIMIT 3
""").show()

// Dates: the text is yyyy/MM/dd so convert it before doing date logic
spark.sql("""
  SELECT to_date(Invoice_Date, 'yyyy/MM/dd') AS sale_date, SUM(Invoice_Amount) AS daily_total
  FROM sales
  GROUP BY to_date(Invoice_Date, 'yyyy/MM/dd')
  ORDER BY sale_date
""").show()

// LATERAL VIEW explode is the SQL version of explode
// Do the explode in a subquery first, Spark does not allow a JOIN directly after LATERAL VIEW
val productSales = spark.sql("""
  SELECT p.name, COUNT(*) AS times_sold, SUM(p.price) AS list_price_total
  FROM (
    SELECT Invoice_Num, product_id
    FROM sales
    LATERAL VIEW explode(Products) items AS product_id
  ) s
  JOIN products p ON p.id = s.product_id
  GROUP BY p.name
  ORDER BY times_sold DESC
""")
productSales.show()


// ============================================================
// 5. DAG WITH MAPPERS AND REDUCERS
// ============================================================
//
// Goal: how many times was each product name sold?
//
//   STAGE (mappers, sales)          STAGE (mappers, products)
//   read sales1.json                read products.txt
//        | flatMap                       | map
//   (product_id, 1)                 (product_id, name)
//        |                               |
//        +----------- SHUFFLE -----------+
//                        |
//                  join  (on product_id)
//                        | map
//                    (name, 1)
//                        |
//                     SHUFFLE
//                        |
//            reduceByKey (reducer)  ->  (name, total)
//                        |
//                 collect / save   (action, this is what runs the DAG)
//
// Narrow steps (map, flatMap, filter) stay in the same stage = MAPPERS
// Wide steps (reduceByKey, join, groupByKey) shuffle and start a new stage = REDUCERS
// Nothing runs until an action (collect, count, save) is called

// Mapper: one invoice -> many (product_id, 1) pairs
val soldIds = sales.select("Products").rdd.flatMap(row => row.getSeq[String](0).map(id => (id, 1)))

// Mapper: product line -> (product_id, name)
// (dots go at the END of each line so this also works when pasted into the shell)
val idNames = sc.textFile(dataDir + productsFile).
  map(line => line.split(",")).
  filter(rec => rec.length == 4).
  map(rec => (rec(0), rec(1)))

// join gives (product_id, (1, name)), then map to (name, 1)
val namePairs = soldIds.join(idNames).map { case (_, (one, name)) => (name, one) }

// Reducer: add up the 1s for each name
val soldCounts = namePairs.reduceByKey((x, y) => x + y)

// Action
soldCounts.collect().foreach(println)

// Print the DAG. Each new indentation level is a shuffle (a new stage). Read it bottom to top
println(soldCounts.toDebugString)

// The DAG (query plan) for SQL / data frames. Exchange = shuffle
productSales.explain(true)

// While the shell is still open you can see the DAG drawn at http://localhost:4040
// Jobs tab -> click a job -> DAG Visualization


// ============================================================
// 6. SAVE OUTPUT
// ============================================================

// mode("overwrite") means you do not have to delete the folders before rerunning
productSales.write.mode("overwrite").json(outputDir + "productsales_json")
productSales.write.mode("overwrite").option("header", true).csv(outputDir + "productsales_csv")
soldCounts.toDF("name", "times_sold").write.mode("overwrite").csv(outputDir + "soldcounts_csv")

// type :quit to leave the shell
