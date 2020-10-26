package kz.ninestones.feature.extract;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.ml.feature.Tokenizer;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class Main {
    public static void main(String[] args) {
        String appName = "featureCreator";
        String masterUrl = "local[*]";
        SparkConf conf = new SparkConf().setAppName(appName).setMaster(masterUrl);
        JavaSparkContext sc = new JavaSparkContext(conf);

        countWordsUsingRDD(sc);

        Tokenizer tokenizer = new Tokenizer().setInputCol("sentence").setOutputCol("words");
    }

    private static void countWordsUsingRDD(JavaSparkContext sc) {
        JavaRDD<String> stringJavaRDD = sc.textFile("C:\\Users\\0\\Downloads\\63495-0.txt");

        Map<String, Long> flattenedRdd = stringJavaRDD.map(r -> r.replaceAll("[^\\w\\s]", ""))
                .map(r -> Arrays.asList(r.split(" ")))
                .flatMap(List::iterator)
                .map(String::toLowerCase).countByValue();

        java.util.Iterator<String> stringIterator = flattenedRdd.keySet().iterator();
        int n = 100;
        System.out.println("<======Output first " + n + " words with their counters.");
        for (int i = 0; i < n; i++) {
            String next = stringIterator.next();
            System.out.println(next + " " + flattenedRdd.get(next));
        }
    }
}
