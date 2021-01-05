package kz.ninestones.feature.repository.entity;

import kz.ninestones.feature.wrappers.BucketAverageSentenceLength;
import kz.ninestones.feature.wrappers.BucketPercentage;
import kz.ninestones.feature.wrappers.BucketTextLengthInThousandWords;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;

import javax.persistence.Entity;
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
import javax.persistence.GeneratedValue;
import javax.persistence.GenerationType;
import javax.persistence.Id;

@Entity
@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder(toBuilder = true)
public class ComputedFeature {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  private Long gutenbergBookId;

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
  private BucketAverageSentenceLength averageSentenceLength;

  private int averageWordLength;

  private int uniqueWordsInThousand;

  private String label;
}
