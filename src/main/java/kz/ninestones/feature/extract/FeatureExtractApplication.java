package kz.ninestones.feature.extract;

import kz.ninestones.feature.repository.entity.ComputedFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

@SpringBootApplication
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
            new ExitCodeGenerator() {
              @Override
              public int getExitCode() {
                // return the error code
                return 0;
              }
            });

    System.exit(exitCode);
  }

  @Bean
  public CommandLineRunner run() {
    return (args) -> {
      log.info("start");

      String appName = "featureCreator";
      String masterUrl = "local[*]";
      String path = "C:\\Users\\0\\Downloads\\63495-0.txt";
      long start = System.currentTimeMillis();

      String content = Files.readString(Paths.get(path), StandardCharsets.UTF_8);

      WordCountSparkDriver wordCountSparkDriver = new WordCountSparkDriver(appName, masterUrl);

      ComputedFeature processed = wordCountSparkDriver.process(content);

      log.info("======= RESULT {}", processed);
      long end = System.currentTimeMillis();

      long runningTimeMillis = end - start;

      log.info(
          String.format(
              "========Total running time %s hours %s minutes %s seconds ========",
              TimeUnit.MILLISECONDS.toHours(runningTimeMillis),
              TimeUnit.MILLISECONDS.toMinutes(runningTimeMillis),
              TimeUnit.MILLISECONDS.toSeconds(runningTimeMillis)));
    };
  }
}
