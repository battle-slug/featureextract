package kz.ninestones.feature.extract;

import org.apache.commons.lang3.StringUtils;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.ml.feature.StopWordsRemover;
import org.apache.spark.ml.feature.Tokenizer;
import org.apache.spark.rdd.RDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.reflect.ClassTag$;
import simplenlg.features.Feature;
import simplenlg.features.NumberAgreement;
import simplenlg.features.Person;
import simplenlg.features.Tense;
import simplenlg.framework.NLGFactory;
import simplenlg.lexicon.Lexicon;
import simplenlg.phrasespec.NPPhraseSpec;
import simplenlg.phrasespec.SPhraseSpec;
import simplenlg.realiser.english.Realiser;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.text.BreakIterator;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class WordCount {

  private static final String ENGLISH = "english";
  private static final String TOKENIZER_OUTPUT = "words";
  private static final String STOP_WORD_REMOVER_OUTPUT = "filtered";
  private static final String TOKENIZER_INPUT = "value";
  private static final String REMOVE_NUMBERS_REGEX = "\\S*\\d+\\S*";
  private static final String REMOVE_PUNCTUATION_REGEX = "[^\\w\\s]";

  private transient SparkSession sparkSession;
  private Dataset<String> text;
  private transient StopWordsRemover stopWordsRemover;
  private transient Tokenizer tokenizer;

  private static final Lexicon lexicon = Lexicon.getDefaultLexicon();

  private static final NLGFactory nlgFactory = new NLGFactory(lexicon);
  private static final Realiser realiser = new Realiser(lexicon);

  private final String path;

  public static void main(String[] args) throws IOException {
    String appName = "featureCreator";
    String masterUrl = "local[*]";
    String path = "C:\\Users\\0\\Downloads\\63495-0.txt";
    long start = System.currentTimeMillis();
    WordCount wordCount = new WordCount(path, appName, masterUrl);
    wordCount.tokenizeRemoveStopWordsAndCountUniqueWords();
    wordCount.tokenizeAndCountSentences(path);

    long end = System.currentTimeMillis();
    System.out.println(
        String.format(
            "========Total running time %s minutes========",
            Math.round((double) (end - start) / 1000 / 60 * 100.0) / 100.0));
  }

  public WordCount(String pathToFile, String appName, String master) {
    this.sparkSession = SparkSession.builder().appName(appName).master(master).getOrCreate();
    this.path = pathToFile;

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

  private void tokenizeRemoveStopWordsAndCountUniqueWords() {
    text = sparkSession.read().text(this.path).toDF().as(Encoders.STRING());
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
                                word.replaceAll(REMOVE_PUNCTUATION_REGEX, "")
                                    // Since it's a raw txt, the underscore is used to emphasize
                                    // words.
                                    .replaceAll("_", ""))
                        .collect(Collectors.toList()))
            .flatMap(List::iterator);
    JavaRDD<String> flatNoNumbers =
        flatNoPunctuation.filter(word -> !word.matches(REMOVE_NUMBERS_REGEX));

    JavaRDD<String> nonEmptyAndLongerThanOne =
        flatNoNumbers.filter(r -> r != null && r.length() > 1);

    JavaRDD<String> singularForms = nonEmptyAndLongerThanOne.map(WordCount::getSingular);

    JavaRDD<String> singularAndInfinitive = singularForms.map(WordCount::getInfinitive);

    long totalWords = singularAndInfinitive.count();

    JavaPairRDD<String, Integer> countOneByWord =
        singularAndInfinitive.mapToPair(
            (PairFunction<String, String, Integer>) word -> new Tuple2<>(word, 1));

    JavaPairRDD<String, Integer> countersByWord =
        countOneByWord.reduceByKey((Function2<Integer, Integer, Integer>) Integer::sum);

    Integer averageWordLength =
        countersByWord.map(counter -> counter._2).reduce((c1, c2) -> (c1 + c2) / 2);

    JavaPairRDD<Integer, String> wordByCounter =
        countersByWord.mapToPair(word -> new Tuple2<>(word._2, word._1));

    JavaPairRDD<Double, String> wordByCounterPercentageInTheText =
        wordByCounter.mapToPair(
            word ->
                new Tuple2<Double, String>(
                    // This gives the number in percents rounded to 3 decimals places.
                    Math.round((word._1 * 100 / (double) totalWords) * 1000) / 1000.0d, word._2));

    JavaPairRDD<Double, String> wordByCounterSorted =
        wordByCounterPercentageInTheText.sortByKey(false);

    System.out.println(
        String.format(
            "=====Total words: %s, average length %s ======== ", totalWords, averageWordLength));
    System.out.println("=============Words counts in desc order:===========");
    for (Tuple2<Double, String> word : wordByCounterSorted.collect()) {
      System.out.println(word._1 + " " + word._2);
    }
  }

  public void tokenizeAndCountSentences(String path) throws IOException {

    String content = Files.readString(Paths.get(path), StandardCharsets.UTF_8);

    String noLineBreaks = content.replaceAll("\n", " ").replaceAll("\r", " ");

    List<String> sentences = new ArrayList<>();

    BreakIterator iterator = BreakIterator.getSentenceInstance(Locale.US);
    iterator.setText(noLineBreaks);
    int start = iterator.first();
    for (int end = iterator.next(); end != BreakIterator.DONE; start = end, end = iterator.next()) {
      sentences.add(noLineBreaks.substring(start, end));
    }

    RDD<String> parallelized =
        sparkSession
            .sparkContext()
            .parallelize(
                JavaConverters.asScalaIteratorConverter(sentences.iterator()).asScala().toSeq(),
                Runtime.getRuntime().availableProcessors(),
                ClassTag$.MODULE$.apply(String.class));
    JavaRDD<String> noTrailingLeadingMultipleSpaces =
        parallelized.toJavaRDD().map(StringUtils::normalizeSpace);

    long totalSentences = noTrailingLeadingMultipleSpaces.count();

    JavaRDD<String> noPunctuation =
        noTrailingLeadingMultipleSpaces.map(
            sentence -> sentence.replaceAll(REMOVE_PUNCTUATION_REGEX, "").replaceAll("_", ""));
    JavaRDD<String> noPunctuationNoNumbers =
        noPunctuation.map(sentence -> sentence.replaceAll(REMOVE_NUMBERS_REGEX, ""));

    JavaRDD<Integer> sentenceLengthsInWords =
        noPunctuationNoNumbers.map(sentence -> sentence.split(" ").length);

    Integer averageSentenceLength = sentenceLengthsInWords.reduce((s1, s2) -> (s1 + s2) / 2);

    JavaPairRDD<Integer, Integer> countersByLengths =
        sentenceLengthsInWords
            .mapToPair((PairFunction<Integer, Integer, Integer>) length -> new Tuple2<>(length, 1))
            .reduceByKey(Integer::sum);

    JavaPairRDD<Integer, Integer> lengthByCounter =
        countersByLengths.mapToPair(counter -> new Tuple2<>(counter._2, counter._1));

    JavaPairRDD<Integer, Integer> sortedCounters = lengthByCounter.sortByKey(false);

    System.out.println(
        String.format(
            "=====Total sentences: %s, average length %s ======== ",
            totalSentences, averageSentenceLength));
    System.out.println("=============Sentence sizes counts in desc order:===========");
    for (Tuple2<Integer, Integer> sentence : sortedCounters.collect()) {
      System.out.println(sentence._1 + " " + sentence._2);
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
