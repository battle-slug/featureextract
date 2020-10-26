package kz;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.ml.feature.Tokenizer;
import org.apache.spark.rdd.RDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import scala.collection.Iterator;

public class Main {
    public static void main(String[] args) {
        String appName = "featureCreator";
        String masterUrl = "local[*]";
        SparkConf conf = new SparkConf().setAppName(appName).setMaster(masterUrl);
        JavaSparkContext sc = new JavaSparkContext(conf);
        SparkSession spark =
                SparkSession.builder().appName(appName).config(conf).master(masterUrl).getOrCreate();

        Dataset<String> stringDataset = spark.read().textFile("C:\\Users\\0\\Downloads\\63495-0.txt");
        Iterator<String> stringIterator1 = stringDataset.rdd().toLocalIterator();
        for (int i = 0; i < 10; i++) {
            String next = stringIterator1.next();
            System.out.println("before!!!!!"+next);
        }

        RDD<String> rdd = stringDataset.map((MapFunction<String, String>) r -> r.replaceAll("[^\\w\\s]", ""),
                Encoders.STRING()).rdd();


        Iterator<String> stringIterator = rdd.toLocalIterator();
        for (int i = 0; i < 10; i++) {
            String next = stringIterator.next();
            System.out.println("after!!!!!"+next);
        }


        Tokenizer tokenizer = new Tokenizer().setInputCol("sentence").setOutputCol("words");

    }
}
