package kz.ninestones.feature.extract;

import edu.stanford.nlp.pipeline.CoreDocument;
import edu.stanford.nlp.pipeline.StanfordCoreNLP;
import edu.stanford.nlp.util.logging.RedwoodConfiguration;
import kz.ninestones.feature.repository.entity.ComputedFeature;
import kz.ninestones.feature.wrappers.Average;
import kz.ninestones.feature.wrappers.BucketAverageSentenceLength;
import kz.ninestones.feature.wrappers.BucketAverageWordLength;
import kz.ninestones.feature.wrappers.BucketPercentage;
import kz.ninestones.feature.wrappers.BucketTextLengthInThousandWords;
import kz.ninestones.feature.wrappers.BucketThousandUniqueWords;
import kz.ninestones.feature.wrappers.Counter;
import kz.ninestones.feature.wrappers.Length;
import kz.ninestones.feature.wrappers.NltkEnglishStopWords;
import kz.ninestones.feature.wrappers.PartOfSpeech;
import kz.ninestones.feature.wrappers.PartOfSpeechBase;
import kz.ninestones.feature.wrappers.Word;
import lombok.extern.slf4j.Slf4j;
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

import java.text.BreakIterator;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class WordCountSparkDriver {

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

  public WordCountSparkDriver(String appName, String master) {
    this.sparkSession = SparkSession.builder().appName(appName).master(master).getOrCreate();

    tokenizer = new Tokenizer().setInputCol(TOKENIZER_INPUT).setOutputCol(TOKENIZER_OUTPUT);

    stopWordsRemover =
        new StopWordsRemover()
            .setInputCol(TOKENIZER_OUTPUT)
            .setOutputCol(STOP_WORD_REMOVER_OUTPUT)
            .setStopWords(NltkEnglishStopWords.get());
  }

  public ComputedFeature process(String content) {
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

    ComputedFeature result = new ComputedFeature();

    processWords(noTrailingLeadingMultipleSpaces, result);
    tokenizeAndCountSentences(noTrailingLeadingMultipleSpaces, result);

    return result;
  }

  public void processWords(JavaRDD<String> sentences, ComputedFeature result) {
    //    text = sparkSession.read().text(path).toDF().as(Encoders.STRING());

    Dataset<String> sentencesDataset =
        sparkSession.createDataset(sentences.rdd(), Encoders.STRING());

    Dataset<Row> tokenized = tokenizer.transform(sentencesDataset);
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

    JavaPairRDD<Long, PartOfSpeechBase> posBaseByPercentage =
        counterByPosBase.mapToPair(
            pos ->
                new Tuple2<Long, PartOfSpeechBase>((pos._2.getValue() * 100 / totalWords), pos._1));

    JavaPairRDD<BucketPercentage, PartOfSpeechBase> posBaseByBucket =
        posBaseByPercentage.mapToPair(pos -> new Tuple2<>(bucketizePercentage(pos._1), pos._2));

    setPosBuckets(result, posBaseByBucket);

    JavaPairRDD<PartOfSpeech, Counter> counterByPos =
        oneByPos.reduceByKey((a, b) -> new Counter(a.getValue() + b.getValue()));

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

    //    JavaPairRDD<Counter, Word> wordByCounter =
    //        countersByWord.mapToPair(word -> new Tuple2<>(word._2, word._1));

    //    JavaPairRDD<Double, Word> wordByCounterPercentageInTheText =
    //        wordByCounter.mapToPair(
    //            word ->
    //                new Tuple2<Double, Word>(
    //                    // This gives the number in percents rounded to 3 decimals places.
    //                    Math.round((word._1.getValue() * 100 / (double) totalWords) * 1000) /
    // 1000.0d,
    //                    word._2));
    //
    //    JavaPairRDD<Double, Word> wordByPercentageSorted =
    //        wordByCounterPercentageInTheText.sortByKey(false);

    result.setTextLengthInThousandWords(bucketizeThousandCounter(averageOfAll.getCount()));
    result.setUniqueWords(bucketizeThousandUniqueWords(totalUniqueWords));
    result.setAverageWordLength(bucketizeWordLength(averageWordLength));
  }

  public void tokenizeAndCountSentences(JavaRDD<String> sentences, ComputedFeature result) {
    JavaRDD<Length> sentenceLengthsInWords =
        sentences.map(sentence -> new Length(sentence.split(" ").length));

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

    //    JavaPairRDD<Length, Counter> countersByLengths =
    //        sentenceLengthsInWords
    //            .mapToPair(
    //                (PairFunction<Length, Length, Counter>)
    //                    length -> new Tuple2<>(length, new Counter(1)))
    //            .reduceByKey((c1, c2) -> new Counter(c1.getValue() + c2.getValue()));
    //
    //    JavaPairRDD<Counter, Length> lengthByCounter =
    //        countersByLengths.mapToPair(counter -> new Tuple2<>(counter._2, counter._1));

    //    JavaPairRDD<Counter, Length> sortedCounters =
    //        lengthByCounter.sortByKey(getCounterComparator(), false);

    long averageSentenceLengthInt =
        averageSentenceLength.getSum() / averageSentenceLength.getCount();

    result.setAverageSentenceLength(bucketizeSentenceLength(averageSentenceLengthInt));
  }

  private void setPosBuckets(
      ComputedFeature result, JavaPairRDD<BucketPercentage, PartOfSpeechBase> posBaseByBucket) {
    for (Tuple2<BucketPercentage, PartOfSpeechBase> tuple : posBaseByBucket.collect()) {
      switch (tuple._2) {
        case NOUN:
          result.setNoun(tuple._1);
          break;
        case VERB:
          result.setVerb(tuple._1);
          break;
        case ADVERB:
          result.setAdverb(tuple._1);
          break;
        case ADJECTIVE:
          result.setAdjective(tuple._1);
          break;
        case FOREIGN_WORD:
          result.setForeignWord(tuple._1);
          break;
        case UNKNOWN:
        case VERB_MODAL:
      }
    }
  }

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

  private static BucketPercentage bucketizePercentage(Long percentage) {
    if (percentage < 5) {
      return BucketPercentage.LESS_THAN_5;
    } else if (percentage == 5 || percentage < 10) {
      return BucketPercentage.BETWEEN_5_10;
    } else if (percentage == 10 || percentage < 20) {
      return BucketPercentage.BETWEEN_10_20;
    } else if (percentage == 20 || percentage < 30) {
      return BucketPercentage.BETWEEN_20_30;
    } else if (percentage == 30 || percentage < 40) {
      return BucketPercentage.BETWEEN_30_40;
    } else if (percentage == 40 || percentage < 50) {
      return BucketPercentage.BETWEEN_40_50;
    } else {
      return BucketPercentage.GREATER_THAN_50;
    }
  }

  private static BucketTextLengthInThousandWords bucketizeThousandCounter(Long counter) {
    long counterThousandsRounded = counter / 1000;

    long remainder = counter % 1000;
    if (remainder > 500) {
      counterThousandsRounded++;
    }

    if (counterThousandsRounded < 10) {
      return BucketTextLengthInThousandWords.LESS_THAN_10;
    } else if (counterThousandsRounded < 30) {
      return BucketTextLengthInThousandWords.BETWEEN_10_30;
    } else if (counterThousandsRounded < 50) {
      return BucketTextLengthInThousandWords.BETWEEN_30_50;
    } else if (counterThousandsRounded < 70) {
      return BucketTextLengthInThousandWords.BETWEEN_50_70;
    } else if (counterThousandsRounded < 90) {
      return BucketTextLengthInThousandWords.BETWEEN_70_90;
    } else if (counterThousandsRounded < 110) {
      return BucketTextLengthInThousandWords.BETWEEN_90_110;
    } else if (counterThousandsRounded < 140) {
      return BucketTextLengthInThousandWords.BETWEEN_110_140;
    } else {
      return BucketTextLengthInThousandWords.GREATER_THAN_140;
    }
  }

  private static BucketAverageSentenceLength bucketizeSentenceLength(Long counter) {
    if (counter < 5) {
      return BucketAverageSentenceLength.LESS_THAN_5;
    } else if (counter < 10) {
      return BucketAverageSentenceLength.BETWEEN_5_10;
    } else if (counter < 20) {
      return BucketAverageSentenceLength.BETWEEN_10_20;
    } else if (counter < 30) {
      return BucketAverageSentenceLength.BETWEEN_20_30;
    } else if (counter < 40) {
      return BucketAverageSentenceLength.BETWEEN_30_40;
    } else if (counter < 50) {
      return BucketAverageSentenceLength.BETWEEN_40_50;
    } else {
      return BucketAverageSentenceLength.GREATER_THAN_50;
    }
  }

  private BucketAverageWordLength bucketizeWordLength(long counter) {
    if (counter < 5) {
      return BucketAverageWordLength.LESS_THAN_5;
    } else if (counter < 7) {
      return BucketAverageWordLength.BETWEEN_5_7;
    } else if (counter < 9) {
      return BucketAverageWordLength.BETWEEN_7_9;
    } else if (counter < 11) {
      return BucketAverageWordLength.BETWEEN_9_11;
    } else if (counter < 13) {
      return BucketAverageWordLength.BETWEEN_11_13;
    } else {
      return BucketAverageWordLength.GREATER_THAN_13;
    }
  }

  private static BucketThousandUniqueWords bucketizeThousandUniqueWords(Long counter) {
    long thousands = counter / 1000;

    if (thousands < 1) {
      return BucketThousandUniqueWords.LESS_THAN_1;
    } else if (thousands < 2) {
      return BucketThousandUniqueWords.BETWEEN_1_2;
    } else if (thousands < 3) {
      return BucketThousandUniqueWords.BETWEEN_2_3;
    } else if (thousands < 4) {
      return BucketThousandUniqueWords.BETWEEN_3_4;
    } else if (thousands < 5) {
      return BucketThousandUniqueWords.BETWEEN_4_5;
    } else if (thousands < 6) {
      return BucketThousandUniqueWords.BETWEEN_5_6;
    } else if (thousands < 7) {
      return BucketThousandUniqueWords.BETWEEN_6_7;
    } else if (thousands < 8) {
      return BucketThousandUniqueWords.BETWEEN_7_8;
    } else if (thousands < 9) {
      return BucketThousandUniqueWords.BETWEEN_8_9;
    } else if (thousands < 10) {
      return BucketThousandUniqueWords.BETWEEN_9_10;
    } else {
      return BucketThousandUniqueWords.GREATER_THAN_10;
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
}
