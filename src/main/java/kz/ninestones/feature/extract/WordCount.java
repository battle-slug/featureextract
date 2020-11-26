package kz.ninestones.feature.extract;

import edu.stanford.nlp.pipeline.CoreDocument;
import edu.stanford.nlp.pipeline.StanfordCoreNLP;
import edu.stanford.nlp.util.logging.RedwoodConfiguration;
import kz.ninestones.feature.extract.wrappers.Average;
import kz.ninestones.feature.extract.wrappers.Counter;
import kz.ninestones.feature.extract.wrappers.Length;
import kz.ninestones.feature.extract.wrappers.NltkEnglishStopWords;
import kz.ninestones.feature.extract.wrappers.PartOfSpeech;
import kz.ninestones.feature.extract.wrappers.PartOfSpeechBase;
import kz.ninestones.feature.extract.wrappers.Word;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class WordCount {

  private static final String ENGLISH = "english";
  private static final String TOKENIZER_OUTPUT = "words";
  private static final String STOP_WORD_REMOVER_OUTPUT = "filtered";
  private static final String TOKENIZER_INPUT = "value";
  private static final String REMOVE_NUMBERS_REGEX = "\\S*\\d+\\S*";
  private static final String REMOVE_PUNCTUATION_REGEX = "[^\\w\\s]";
  private static final int LINES_TO_SHOW = 50;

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
    wordCount.processWords();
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

    tokenizer = new Tokenizer().setInputCol(TOKENIZER_INPUT).setOutputCol(TOKENIZER_OUTPUT);

    stopWordsRemover =
        new StopWordsRemover()
            .setInputCol(TOKENIZER_OUTPUT)
            .setOutputCol(STOP_WORD_REMOVER_OUTPUT)
            .setStopWords(NltkEnglishStopWords.get());
  }

  private void processWords() {
    text = sparkSession.read().text(this.path).toDF().as(Encoders.STRING());
    //    text.show(100);

    Dataset<Row> tokenized = tokenizer.transform(text);
    Dataset<Row> withoutStopWords = stopWordsRemover.transform(tokenized);
    JavaRDD<Row> filtered = withoutStopWords.select(STOP_WORD_REMOVER_OUTPUT).toJavaRDD();

    JavaRDD<Stream<Word>> javaRDDWords =
        filtered.map(row -> row.getList(0).stream().map(r -> (new Word((String) r))));
    JavaRDD<Word> flatNoPunctuation =
        javaRDDWords
            .map(
                row ->
                    row.map(
                            word ->
                                // Leave only words
                                new Word(
                                    word.getValue()
                                        .replaceAll(REMOVE_PUNCTUATION_REGEX, "")
                                        // Since it's a raw txt, the underscore is used to emphasize
                                        // words.
                                        .replaceAll("_", "")))
                        .collect(Collectors.toList()))
            .flatMap(List::iterator);
    JavaRDD<Word> flatNoNumbers =
        flatNoPunctuation.filter(word -> !word.getValue().matches(REMOVE_NUMBERS_REGEX));

    JavaRDD<Word> nonEmptyAndLongerThanOne =
        flatNoNumbers.filter(r -> r.getValue() != null && r.getValue().length() > 1);

    JavaRDD<Word> singularForms =
        nonEmptyAndLongerThanOne.map(word -> new Word(getSingularIfNoun(word.getValue())));

    JavaRDD<Word> singularAndInfinitive =
        singularForms.map(word -> new Word(getBaseIfVerb(word.getValue())));

    long totalWords = singularAndInfinitive.count();

    JavaPairRDD<PartOfSpeech, Counter> oneByPos =
        singularAndInfinitive.mapToPair(
            (PairFunction<Word, PartOfSpeech, Counter>)
                word -> new Tuple2<>(getPOSForSingleWord(word.getValue()), new Counter(1)));

    JavaPairRDD<PartOfSpeechBase, Counter> oneByPosBase =
        oneByPos.mapToPair(
            (PairFunction<Tuple2<PartOfSpeech, Counter>, PartOfSpeechBase, Counter>)
                tuple -> new Tuple2<>(getPosBase(tuple._1), tuple._2));

    JavaPairRDD<PartOfSpeechBase, Counter> counterByPosBase =
        oneByPosBase.reduceByKey((a, b) -> new Counter(a.getValue() + b.getValue()));

    JavaPairRDD<Double, PartOfSpeechBase> posBaseByPercentage =
        counterByPosBase.mapToPair(
            pos ->
                new Tuple2<Double, PartOfSpeechBase>(
                    // This gives the number in percents rounded to 3 decimals places.
                    Math.round((pos._2.getValue() * 100 / (double) totalWords) * 1000) / 1000.0d,
                    pos._1));

    System.out.println("======Parts of the speech BASE with percentage======");

    for (Tuple2<Double, PartOfSpeechBase> tuple : posBaseByPercentage.collect()) {
      System.out.println(tuple._2 + " -> " + tuple._1);
    }

    JavaPairRDD<PartOfSpeech, Counter> counterByPos =
        oneByPos.reduceByKey((a, b) -> new Counter(a.getValue() + b.getValue()));

    System.out.println("======Parts of the speech with counters======");

    for (Tuple2<PartOfSpeech, Counter> tuple : counterByPos.collect()) {
      System.out.println(tuple._1 + " -> " + tuple._2.getValue());
    }

    JavaRDD<Average> averageByWord =
        singularAndInfinitive.map(
            word -> Average.builder().count(1).sum(word.getValue().length()).build());

    Average averageOfAll =
        averageByWord.reduce(
            (c1, c2) ->
                Average.builder()
                    .sum(c1.getSum() + c2.getSum())
                    .count(c1.getCount() + c2.getCount())
                    .build());

    long averageWordLength = averageOfAll.getSum() / averageOfAll.getCount();

    JavaPairRDD<Word, Counter> countOneByWord =
        singularAndInfinitive.mapToPair(
            (PairFunction<Word, Word, Counter>) word -> new Tuple2<>(word, new Counter(1)));

    JavaPairRDD<Word, Counter> countersByWord =
        countOneByWord.reduceByKey(
            (Function2<Counter, Counter, Counter>)
                (a, b) -> new Counter(a.getValue() + b.getValue()));

    long totalUniqueWords = countersByWord.keys().count();

    JavaPairRDD<Counter, Word> wordByCounter =
        countersByWord.mapToPair(word -> new Tuple2<>(word._2, word._1));

    JavaPairRDD<Double, Word> wordByCounterPercentageInTheText =
        wordByCounter.mapToPair(
            word ->
                new Tuple2<Double, Word>(
                    // This gives the number in percents rounded to 3 decimals places.
                    Math.round((word._1.getValue() * 100 / (double) totalWords) * 1000) / 1000.0d,
                    word._2));

    JavaPairRDD<Double, Word> wordByPercentageSorted =
        wordByCounterPercentageInTheText.sortByKey(false);

    System.out.println(
        String.format(
            "===Total words from average object %s, total unique words %s, sum of lengths %s, "
                + "average length"
                + " %s === ",
            averageOfAll.getCount(), totalUniqueWords, averageOfAll.getSum(), averageWordLength));
    System.out.println("=============Words counts in desc order:===========");

    int counter = 0;
    for (Tuple2<Double, Word> word : wordByPercentageSorted.collect()) {
      System.out.println(word._1 + " " + word._2);
      if (counter == LINES_TO_SHOW) {
        break;
      }
      counter++;
    }
  }

  private static PartOfSpeechBase getPosBase(PartOfSpeech partOfSpeech) {
    String tag = partOfSpeech.getTag();
    if (tag.startsWith("VB")) {
      return PartOfSpeechBase.VERB;
    } else if (tag.startsWith("N")) {
      return PartOfSpeechBase.NOUN;
    } else if (tag.startsWith("JJ")) {
      return PartOfSpeechBase.ADJECTIVE;
    } else if (tag.startsWith("RB")) {
      return PartOfSpeechBase.ADVERB;
    } else if (tag.startsWith("FW")) {
      return PartOfSpeechBase.FOREIGN_WORD;
    }

    return PartOfSpeechBase.UNKNOWN;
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

    JavaRDD<String> noPunctuation =
        parallelized
            .toJavaRDD()
            .map(
                sentence ->
                    sentence.replaceAll(REMOVE_PUNCTUATION_REGEX, " ").replaceAll("_", " "));
    JavaRDD<String> noPunctuationNoNumbers =
        noPunctuation.map(sentence -> sentence.replaceAll(REMOVE_NUMBERS_REGEX, ""));

    JavaRDD<String> noTrailingLeadingMultipleSpaces =
        noPunctuationNoNumbers.map(StringUtils::normalizeSpace);

    long totalSentences = noTrailingLeadingMultipleSpaces.count();

    JavaRDD<Length> sentenceLengthsInWords =
        noTrailingLeadingMultipleSpaces.map(sentence -> new Length(sentence.split(" ").length));

    JavaRDD<Average> lengths =
        sentenceLengthsInWords.map(
            length -> Average.builder().count(1).sum(length.getValue()).build());

    Average averageSentenceLength =
        lengths.reduce(
            (c1, c2) ->
                Average.builder()
                    .sum(c1.getSum() + c2.getSum())
                    .count(c1.getCount() + c2.getCount())
                    .build());

    JavaPairRDD<Length, Counter> countersByLengths =
        sentenceLengthsInWords
            .mapToPair(
                (PairFunction<Length, Length, Counter>)
                    length -> new Tuple2<>(length, new Counter(1)))
            .reduceByKey((c1, c2) -> new Counter(c1.getValue() + c2.getValue()));

    JavaPairRDD<Counter, Length> lengthByCounter =
        countersByLengths.mapToPair(counter -> new Tuple2<>(counter._2, counter._1));

    JavaPairRDD<Counter, Length> sortedCounters =
        lengthByCounter.sortByKey(getCounterComparator(), false);

    System.out.println(
        String.format(
            "=====Total sentences: %s, average length %s ======== ",
            totalSentences, averageSentenceLength.getSum() / averageSentenceLength.getCount()));
    System.out.println("=============Sentence sizes counts in desc order:===========");
    int counter = 0;
    for (Tuple2<Counter, Length> sentence : sortedCounters.collect()) {
      System.out.println(sentence._1 + " " + sentence._2);
      if (counter == LINES_TO_SHOW) {
        break;
      }
      counter++;
    }
  }

  // https://www.ling.upenn.edu/courses/Fall_2003/ling001/penn_treebank_pos.html
  private static PartOfSpeech getPOSForSingleWord(String word) {
    // Disable logging
    RedwoodConfiguration.current().clear().apply();
    // set up pipeline properties
    Properties props = new Properties();
    // set the list of annotators to run
    props.setProperty("annotators", "tokenize,ssplit,pos");
    // build pipeline
    StanfordCoreNLP pipeline = new StanfordCoreNLP(props);
    // create a document object
    CoreDocument document = pipeline.processToCoreDocument(word);
    // display tokens
    return PartOfSpeech.get(document.tokens().get(0).tag());
  }

  private static SerializableComparator<Counter> getCounterComparator() {
    return (c1, c2) -> (int) (c1.getValue() - c2.getValue());
  }

  private static String getSingularIfNoun(String word) {
    NPPhraseSpec subject = nlgFactory.createNounPhrase(word);
    subject.setFeature(Feature.NUMBER, NumberAgreement.SINGULAR);
    return realiser.realise(subject.getNoun()).toString();
  }

  private static String getBaseIfVerb(String word) {
    SPhraseSpec p = nlgFactory.createClause();
    p.setVerb(word);
    p.setFeature(Feature.TENSE, Tense.PRESENT);
    p.setFeature(Feature.PERSON, Person.SECOND);
    return realiser.realise(p).toString();
  }
}
