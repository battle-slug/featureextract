package kz.ninestones.feature.wrappers;

/**
 * Basic buckets intended for using with POS. Lower boundary inclusive, upper boundary exclusive.
 */
public enum BucketPercentage {
  LESS_THAN_5,
  BETWEEN_5_10,
  BETWEEN_10_20,
  BETWEEN_20_30,
  BETWEEN_30_40,
  BETWEEN_40_50,
  GREATER_THAN_50;

  public static BucketPercentage create(Long percentage) {
    if (percentage < 5) {
      return BucketPercentage.LESS_THAN_5;
    } else if (percentage < 10) {
      return BucketPercentage.BETWEEN_5_10;
    } else if (percentage < 20) {
      return BucketPercentage.BETWEEN_10_20;
    } else if (percentage < 30) {
      return BucketPercentage.BETWEEN_20_30;
    } else if (percentage < 40) {
      return BucketPercentage.BETWEEN_30_40;
    } else if (percentage < 50) {
      return BucketPercentage.BETWEEN_40_50;
    } else {
      return BucketPercentage.GREATER_THAN_50;
    }
  }
}
