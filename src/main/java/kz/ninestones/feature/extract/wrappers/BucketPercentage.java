package kz.ninestones.feature.extract.wrappers;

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
}
