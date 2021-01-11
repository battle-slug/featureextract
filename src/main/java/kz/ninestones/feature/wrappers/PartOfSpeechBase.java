package kz.ninestones.feature.wrappers;

/**
 * Enum representing very basic part-of-speech: say, all nouns including plurals just become nouns,
 * all verbs including past and future form become just verbs etc.
 */
public enum PartOfSpeechBase {
  ADJECTIVE,
  /* This category includes most words that end in -ly as well as degree
   * words like quite, too and very, posthead modi ers like enough and
   * indeed (as in good enough, very well indeed), and negative markers like
   * not, n't and never.
   */
  ADVERB,
  FOREIGN_WORD,
  NOUN,
  /* All verbs excluding modal verbs.
   */
  VERB,
  /* This category includes all verbs that don't take an -s ending in the
   * third person singular present: can, could, (dare), may, might, must,
   * ought, shall, should, will, would.
   */
  VERB_MODAL,
  UNKNOWN;

  public static PartOfSpeechBase create(PartOfSpeech partOfSpeech) {
    String tag = partOfSpeech.getTag();
    if (tag.startsWith("VB")) {
      return VERB;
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
