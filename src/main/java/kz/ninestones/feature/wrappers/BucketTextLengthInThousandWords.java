package kz.ninestones.feature.wrappers;

/** Basic buckets for average sentence length in words. */
public enum BucketTextLengthInThousandWords {
  LESS_THAN_10,
  BETWEEN_10_30,
  BETWEEN_30_50,
  BETWEEN_50_70,
  BETWEEN_70_90,
  BETWEEN_90_110,
  BETWEEN_110_140,
  GREATER_THAN_140;

  public static BucketTextLengthInThousandWords create(Long counter) {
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
}
