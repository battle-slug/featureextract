package kz.ninestones.feature.wrappers;

/** Basic buckets for average sentence length in words. */
public enum BucketAverageSentenceLength {
  LESS_THAN_5,
  BETWEEN_5_10,
  BETWEEN_10_20,
  BETWEEN_20_30,
  BETWEEN_30_40,
  BETWEEN_40_50,
  GREATER_THAN_50;

  public static BucketAverageSentenceLength create(Long counter) {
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
}
