package kz.ninestones.feature.extract;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.ml.feature.StopWordsRemover;
import org.apache.spark.ml.feature.Tokenizer;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class WordCount {

  private transient SparkSession sparkSession;
  private Dataset<String> text;
  private transient StopWordsRemover stopWordsRemover;
  private transient Tokenizer tokenizer;

  public static void main(String[] args) {
    String appName = "featureCreator";
    String masterUrl = "local[*]";

    WordCount wordCount = new WordCount(appName, masterUrl);
    wordCount.removeStopWordsWithSqlContext();
  }

  public WordCount(String appName, String master) {
    this.sparkSession = SparkSession.builder().appName(appName).master(master).getOrCreate();
    text =
        sparkSession
            .read()
            .text("C:\\Users\\0\\Downloads\\63495-0.txt")
            .toDF()
            .as(Encoders.STRING());

    String[] defaultStopWords = StopWordsRemover.loadDefaultStopWords("english");
    stopWordsRemover =
        new StopWordsRemover()
            .setInputCol("words")
            .setOutputCol("filtered")
            .setStopWords(defaultStopWords);

    for (String string : defaultStopWords) {
      System.out.println(string);
    }

    tokenizer = new Tokenizer().setInputCol("value").setOutputCol("words");
  }

  private void removeStopWordsWithSqlContext() {

    text.show(100);

    Dataset<Row> tokenized = tokenizer.transform(text);

    Dataset<Row> withoutStopWords = stopWordsRemover.transform(tokenized);

    JavaRDD<Row> filtered = withoutStopWords.select("filtered").toJavaRDD();

    JavaRDD<Stream<String>> javaRDDWords =
        filtered.map(row -> row.getList(0).stream().map(r -> ((String) r)));

    JavaRDD<String> flatNoPunctuation =
        javaRDDWords
            .map(
                row ->
                    row.map(
                            word ->
                                word.replaceAll("[^\\w\\s]", "")
                                    // Since it's a raw txt, the underscore is used to emphasize
                                    // words.
                                    .replaceAll("_", ""))
                        .collect(Collectors.toList()))
            .flatMap(List::iterator);

    JavaRDD<String> flatNoNumbers = flatNoPunctuation.filter(word -> !word.matches("\\S*\\d+\\S*"));

    JavaPairRDD<String, Integer> javaPairRDD =
        flatNoNumbers.mapToPair(
            (PairFunction<String, String, Integer>) word -> new Tuple2<>(word, 1));

    JavaPairRDD<String, Integer> counted =
        javaPairRDD.reduceByKey((Function2<Integer, Integer, Integer>) (x, y) -> x + y);

    JavaPairRDD<Integer, String> rekeyed =
        counted.mapToPair(word -> new Tuple2<>(word._2, word._1));

    JavaPairRDD<Integer, String> countedSorted = rekeyed.sortByKey(false);

    for (Tuple2<Integer, String> word : countedSorted.collect()) {
      System.out.println(word._1 + " " + word._2);
    }
  }

  private static void countWordsUsingRDD(String appName, String master) {
    SparkConf conf = new SparkConf().setAppName(appName).setMaster(master);
    JavaSparkContext sc = new JavaSparkContext(conf);

    JavaRDD<String> stringJavaRDD = sc.textFile("C:\\Users\\0\\Downloads\\63495-0.txt");

    Map<String, Long> flattenedRdd =
        stringJavaRDD
            .map(r -> r.replaceAll("[^\\w\\s]", ""))
            .map(r -> Arrays.asList(r.split(" ")))
            .flatMap(List::iterator)
            .map(String::toLowerCase)
            .countByValue();

    java.util.Iterator<String> stringIterator = flattenedRdd.keySet().iterator();
    int n = 100;
    System.out.println("<======Output first " + n + " words with their counters.");
    for (int i = 0; i < n; i++) {
      String next = stringIterator.next();
      System.out.println(next + " " + flattenedRdd.get(next));
    }
  }
}
