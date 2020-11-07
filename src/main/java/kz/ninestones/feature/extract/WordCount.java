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
import simplenlg.features.Feature;
import simplenlg.features.NumberAgreement;
import simplenlg.features.Person;
import simplenlg.features.Tense;
import simplenlg.framework.NLGFactory;
import simplenlg.lexicon.Lexicon;
import simplenlg.phrasespec.NPPhraseSpec;
import simplenlg.phrasespec.SPhraseSpec;
import simplenlg.realiser.english.Realiser;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class WordCount {

  private static final String ENGLISH = "english";
  private static final String TOKENIZER_OUTPUT = "words";
  private static final String STOP_WORD_REMOVER_OUTPUT = "filtered";
  private static final String TOKENIZER_INPUT = "value";

  private transient SparkSession sparkSession;
  private Dataset<String> text;
  private transient StopWordsRemover stopWordsRemover;
  private transient Tokenizer tokenizer;

  private static final Lexicon lexicon = Lexicon.getDefaultLexicon();

  private static final NLGFactory nlgFactory = new NLGFactory(lexicon);
  private static final Realiser realiser = new Realiser(lexicon);

  public static void main(String[] args) {
    String appName = "featureCreator";
    String masterUrl = "local[*]";
    long start = System.currentTimeMillis();
    WordCount wordCount = new WordCount(appName, masterUrl);
    wordCount.tokenizeAndRemoveStopWords();
    long end = System.currentTimeMillis();
    System.out.println(
        String.format(
            "========Total running time %s minutes========",
            Math.round((double) (end - start) / 1000 / 60 * 100.0) / 100.0));
  }

  public WordCount(String appName, String master) {
    this.sparkSession = SparkSession.builder().appName(appName).master(master).getOrCreate();
    text =
        sparkSession
            .read()
            .text("C:\\Users\\0\\Downloads\\63495-0.txt")
            .toDF()
            .as(Encoders.STRING());

    String[] defaultStopWords = StopWordsRemover.loadDefaultStopWords(ENGLISH);

    System.out.println("==========Default stop words used:===========");
    for (String string : defaultStopWords) {
      System.out.println(string);
    }

    tokenizer = new Tokenizer().setInputCol(TOKENIZER_INPUT).setOutputCol(TOKENIZER_OUTPUT);

    stopWordsRemover =
        new StopWordsRemover()
            .setInputCol(TOKENIZER_OUTPUT)
            .setOutputCol(STOP_WORD_REMOVER_OUTPUT)
            .setStopWords(defaultStopWords);
  }

  private void tokenizeAndRemoveStopWords() {

    text.show(100);

    Dataset<Row> tokenized = tokenizer.transform(text);
    Dataset<Row> withoutStopWords = stopWordsRemover.transform(tokenized);
    JavaRDD<Row> filtered = withoutStopWords.select(STOP_WORD_REMOVER_OUTPUT).toJavaRDD();

    JavaRDD<Stream<String>> javaRDDWords =
        filtered.map(row -> row.getList(0).stream().map(r -> ((String) r)));
    JavaRDD<String> flatNoPunctuation =
        javaRDDWords
            .map(
                row ->
                    row.map(
                            word ->
                                // Leave only words
                                word.replaceAll("[^\\w\\s]", "")
                                    // Since it's a raw txt, the underscore is used to emphasize
                                    // words.
                                    .replaceAll("_", ""))
                        .collect(Collectors.toList()))
            .flatMap(List::iterator);
    JavaRDD<String> flatNoNumbers = flatNoPunctuation.filter(word -> !word.matches("\\S*\\d+\\S*"));

    JavaRDD<String> nonEmptyAndLongerThanOne =
        flatNoNumbers.filter(r -> r != null && r.length() > 1);

    JavaRDD<String> singularForms = nonEmptyAndLongerThanOne.map(WordCount::getSingular);

    JavaRDD<String> singularAndInfinitive = singularForms.map(WordCount::getInfinitive);

    JavaPairRDD<String, Integer> countOneByWord =
        singularAndInfinitive.mapToPair(
            (PairFunction<String, String, Integer>) word -> new Tuple2<>(word, 1));

    JavaPairRDD<String, Integer> countersByWord =
        countOneByWord.reduceByKey((Function2<Integer, Integer, Integer>) Integer::sum);

    JavaPairRDD<Integer, String> wordByCounter =
        countersByWord.mapToPair(word -> new Tuple2<>(word._2, word._1));

    JavaPairRDD<Integer, String> wordByCounterSorted = wordByCounter.sortByKey(false);

    System.out.println("=============Words counts in desc order:===========");
    for (Tuple2<Integer, String> word : wordByCounterSorted.collect()) {
      System.out.println(word._1 + " " + word._2);
    }
  }

  private static String getSingular(String word) {
    NPPhraseSpec subject = nlgFactory.createNounPhrase(word);
    subject.setFeature(Feature.NUMBER, NumberAgreement.SINGULAR);
    return realiser.realise(subject.getNoun()).toString();
  }

  private static String getInfinitive(String word) {
    SPhraseSpec p = nlgFactory.createClause();
    p.setVerb(word);
    p.setFeature(Feature.TENSE, Tense.PRESENT);
    p.setFeature(Feature.PERSON, Person.SECOND);
    return realiser.realise(p).toString();
  }

  // First attempt, not supposed to be used, leaving for historical consulting purposes.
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
