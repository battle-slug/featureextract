package kz.ninestones.feature.repository;

import kz.ninestones.feature.repository.entity.ComputedFeature;
import org.springframework.data.repository.CrudRepository;

public interface ComputedFeatureRepository extends CrudRepository<ComputedFeature, Long> {

  ComputedFeature findById(long id);
  ComputedFeature findByGutenbergBookId(long id);
}
