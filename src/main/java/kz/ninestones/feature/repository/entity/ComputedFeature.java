package kz.ninestones.feature.repository.entity;

import kz.ninestones.feature.wrappers.BucketAverageSentenceOrWordLength;
import kz.ninestones.feature.wrappers.BucketPercentage;
import kz.ninestones.feature.wrappers.BucketTextLengthInThousandWords;
import kz.ninestones.feature.wrappers.BucketThousandUniqueWords;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

import javax.persistence.Entity;
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
import javax.persistence.Id;

@Entity
@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder(toBuilder = true)
public class ComputedFeature {
  @Id private Long id;

  private String gutenbergBookId;

  @Enumerated(EnumType.STRING)
  private BucketPercentage noun;

  @Enumerated(EnumType.STRING)
  private BucketPercentage verb;

  @Enumerated(EnumType.STRING)
  private BucketPercentage adjective;

  @Enumerated(EnumType.STRING)
  private BucketPercentage adverb;

  @Enumerated(EnumType.STRING)
  private BucketPercentage foreignWord;

  @Enumerated(EnumType.STRING)
  private BucketTextLengthInThousandWords textLengthInThousandWords;

  @Enumerated(EnumType.STRING)
  private BucketAverageSentenceOrWordLength averageSentenceLength;

  @Enumerated(EnumType.STRING)
  private BucketAverageSentenceOrWordLength averageWordLength;

  @Enumerated(EnumType.STRING)
  private BucketThousandUniqueWords uniqueWords;
}
