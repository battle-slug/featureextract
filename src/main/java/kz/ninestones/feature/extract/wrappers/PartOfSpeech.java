package kz.ninestones.feature.extract.wrappers;

/**
 * Represents the English parts-of-speech, encoded using the de facto <a
 * href="http://www.cis.upenn.edu/~treebank/">Penn Treebank Project</a> standard.
 *
 * @see <a href="ftp://ftp.cis.upenn.edu/pub/treebank/doc/tagguide.ps.gz">Penn Treebank
 *     Specification</a>
 */
public enum PartOfSpeech {
  ADJECTIVE("JJ"),
  ADJECTIVE_COMPARATIVE("JJR"),
  ADJECTIVE_SUPERLATIVE("JJS"),

  /* This category includes most words that end in -ly as well as degree
   * words like quite, too and very, posthead modi ers like enough and
   * indeed (as in good enough, very well indeed), and negative markers like
   * not, n't and never.
   */
  ADVERB("RB"),

  /* Adverbs with the comparative ending -er but without a strictly comparative
   * meaning, like <i>later</i> in <i>We can always come by later</i>, should
   * simply be tagged as RB.
   */
  ADVERB_COMPARATIVE("RBR"),
  ADVERB_SUPERLATIVE("RBS"),

  /* This category includes how, where, why, etc.
   */
  ADVERB_WH("WRB"),

  /* This category includes and, but, nor, or, yet (as in Y et it's cheap,
   * cheap yet good), as well as the mathematical operators plus, minus, less,
   * times (in the sense of "multiplied by") and over (in the sense of "divided
   * by"), when they are spelled out. <i>For</i> in the sense of "because" is
   * a coordinating conjunction (CC) rather than a subordinating conjunction.
   */
  CONJUNCTION_COORDINATING("CC"),
  CONJUNCTION_SUBORDINATING("IN"),
  CARDINAL_NUMBER("CD"),
  DETERMINER("DT"),

  /* This category includes which, as well as that when it is used as a
   * relative pronoun.
   */
  DETERMINER_WH("WDT"),
  EXISTENTIAL_THERE("EX"),
  FOREIGN_WORD("FW"),

  LIST_ITEM_MARKER("LS"),

  NOUN("NN"),
  NOUN_PLURAL("NNS"),
  NOUN_PROPER_SINGULAR("NNP"),
  NOUN_PROPER_PLURAL("NNPS"),

  PREDETERMINER("PDT"),
  POSSESSIVE_ENDING("POS"),

  PRONOUN_PERSONAL("PRP"),
  PRONOUN_POSSESSIVE("PRP$"),

  /* This category includes the wh-word whose.
   */
  PRONOUN_POSSESSIVE_WH("WP$"),

  /* This category includes what, who and whom.
   */
  PRONOUN_WH("WP"),

  PARTICLE("RP"),

  /* This tag should be used for mathematical, scientific and technical symbols
   * or expressions that aren't English words. It should not used for any and
   * all technical expressions. For instance, the names of chemicals, units of
   * measurements (including abbreviations thereof) and the like should be
   * tagged as nouns.
   */
  SYMBOL("SYM"),
  TO("TO"),

  /* This category includes my (as in M y, what a gorgeous day), oh, please,
   * see (as in See, it's like this), uh, well and yes, among others.
   */
  INTERJECTION("UH"),

  VERB("VB"),
  VERB_PAST_TENSE("VBD"),
  VERB_PARTICIPLE_PRESENT("VBG"),
  VERB_PARTICIPLE_PAST("VBN"),
  VERB_SINGULAR_PRESENT_NONTHIRD_PERSON("VBP"),
  VERB_SINGULAR_PRESENT_THIRD_PERSON("VBZ"),

  /* This category includes all verbs that don't take an -s ending in the
   * third person singular present: can, could, (dare), may, might, must,
   * ought, shall, should, will, would.
   */
  VERB_MODAL("MD"),

  /* Stanford.
   */
  SENTENCE_TERMINATOR("."),

  UNKNOWN("unknown");

  private final String tag;

  private PartOfSpeech(String tag) {
    this.tag = tag;
  }

  protected String getTag() {
    return this.tag;
  }

  public static PartOfSpeech get(String value) {
    for (PartOfSpeech v : values()) {
      if (value.equals(v.getTag())) {
        return v;
      }
    }

    return UNKNOWN;
  }
}
