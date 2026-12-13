// Code by James Faloon Dec 2026 
// Template for and RDD based spark project make sure to clone this repository and use it as a template for the exam 
// if you have to use a .txt file for the long answer 


// Get the home directory of the user for the exam it will be /home/hadoopuser 
val homeDir = System.getProperty("user.home")

val dataFile = "products.txt"

// Load the text file into an RDD if the exam does not ask for loading from hdfs make sure to load the file from the home directory of the user under the BigDataFinalExam/data directory. The file is called products.txt and is located in the data directory of the exam repo.
val lines = sc.textFile("file://" + homeDir + "/BigDataFinalExam/data/" + dataFile)
// val hdfslines = sc.textFile("/finalexam/data/")


val records = lines.map(ln => ln.split(","))

// Columns are id,name,price,quantity. Keep (name, price) and drop any malformed rows
val pairs = records.flatMap(rec => scala.util.Try((rec(1), rec(2).toInt)).toOption)

pairs.cache()

val maxPrice = pairs.reduceByKey((x, y) => Math.max(x, y))

val minPrice = pairs.reduceByKey((x, y) => Math.min(x, y))

maxPrice.collect().foreach(println)

// saveAsTextFile fails if the output folder already exists, delete both folders before rerunning
maxPrice.saveAsTextFile("file://" + homeDir + "/BigDataFinalExam/output/maxoutput")

minPrice.saveAsTextFile("file://" + homeDir + "/BigDataFinalExam/output/minmaxoutput")


