package kz.ninestones.feature.extract;

import kz.ninestones.feature.repository.ComputedFeatureRepository;
import kz.ninestones.feature.repository.entity.ComputedFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@SpringBootApplication
@ComponentScan({"kz.ninestones.feature.repository"})
@EntityScan("kz.ninestones.feature.repository.entity")
@EnableJpaRepositories("kz.ninestones.feature.repository")
public class FeatureExtractApplication {

  private static final Logger log = LoggerFactory.getLogger(FeatureExtractApplication.class);

  public static void main(String[] args) {
    //    SpringApplication application = new SpringApplication(FeatureExtractApplication.class);
    //    application.setWebApplicationType(WebApplicationType.NONE);
    //    application.run();
    ConfigurableApplicationContext ctx =
        new SpringApplicationBuilder(FeatureExtractApplication.class)
            .web(WebApplicationType.NONE)
            .run();

    int exitCode =
        SpringApplication.exit(
            ctx,
            () -> {
              // return the error code
              return 0;
            });

    System.exit(exitCode);
  }

  @Bean
  public CommandLineRunner run(ComputedFeatureRepository computedFeatureRepository) {
    return (args) -> {
      //      if (args[0].equals("extract")) {
      //        this.generateFeatures(computedFeatureRepository);
      //      } else {
      //        String pathToIds = args[1];
      //        String pathToLabels = args[2];
      this.writeLabels(
          computedFeatureRepository,
          "C:\\Users\\0\\Downloads\\books.csv",
          "C:\\Users\\0\\Downloads\\labels.csv");
      //      }
    };
  }

  private void writeLabels(
      ComputedFeatureRepository computedFeatureRepository, String pathToIds, String pathToLabels)
      throws IOException {
    List<String> idsFile =
        Files.lines(Paths.get(pathToIds), StandardCharsets.UTF_8).collect(Collectors.toList());
    List<String> labelsFile =
        Files.lines(Paths.get(pathToLabels), StandardCharsets.UTF_8).collect(Collectors.toList());
    log.warn(
        "=======Writing labels, total {}, total ids {}.=======",
        labelsFile.size(),
        idsFile.size() - 1);
    for (int i = 0; i < labelsFile.size(); i++) {
      Long id = Long.parseLong(idsFile.get(i + 1).split(",")[0]);
      ComputedFeature book = computedFeatureRepository.findById(id).get();
      book.setLabel(labelsFile.get(i).trim());
      computedFeatureRepository.save(book);
    }
    log.warn("Done writing labels.");
  }

  private void generateFeatures(ComputedFeatureRepository computedFeatureRepository)
      throws IOException {
    String appName = "featureCreator";
    String masterUrl = "local[*]";
    String path = "C:\\Users\\0\\Downloads\\gutenberg_en\\";
    String pathToContent = "C:\\Users\\0\\Downloads\\gutenberg.txt";
    long start = System.currentTimeMillis();

    WordCountSparkDriver wordCountSparkDriver = new WordCountSparkDriver(appName, masterUrl);

    Stream<String> contentFile = Files.lines(Paths.get(pathToContent), StandardCharsets.UTF_8);

    AtomicInteger success = new AtomicInteger();
    AtomicInteger failed = new AtomicInteger();

    contentFile.forEach(
        file -> {
          try {
            String[] split = file.split("\\.");
            long bookId = Long.parseLong(split[0]);
            String content = Files.readString(Paths.get(path + file), StandardCharsets.UTF_8);
            ComputedFeature byGutenbergBookId =
                computedFeatureRepository.findByGutenbergBookId(bookId);
            if (byGutenbergBookId != null) {
              log.warn("File {} already processed.", file);
              return;
            }
            ComputedFeature processed = wordCountSparkDriver.process(content);
            processed.setGutenbergBookId(bookId);
            success.getAndIncrement();
            computedFeatureRepository.save(processed);
            if (success.get() % 1000 == 0) {

              long end = System.currentTimeMillis();
              long runningTimeMillis = end - start;

              log.warn(
                  String.format(
                      "========SO FAR RUNNING TIME %s HOURS %s MINUTES, READ %s, FAILED %s "
                          + "========",
                      TimeUnit.MILLISECONDS.toHours(runningTimeMillis),
                      TimeUnit.MILLISECONDS.toMinutes(runningTimeMillis),
                      success.get(),
                      failed.get()));
            }
          } catch (Exception e) {
            log.error("File {} failed: {}", file, e.getMessage());
            failed.getAndIncrement();
          }
        });

    long end = System.currentTimeMillis();

    long runningTimeMillis = end - start;

    log.info(
        String.format(
            "========TOTAL RUNNING TIME %s HOURS %s MINUTES %s SECONDS, READ %s, FAILED %s "
                + "========",
            TimeUnit.MILLISECONDS.toHours(runningTimeMillis),
            TimeUnit.MILLISECONDS.toMinutes(runningTimeMillis),
            TimeUnit.MILLISECONDS.toSeconds(runningTimeMillis),
            success.get(),
            failed.get()));
  }
}
