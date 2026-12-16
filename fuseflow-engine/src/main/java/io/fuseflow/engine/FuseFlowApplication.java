package io.fuseflow.engine;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Entry point for the FuseFlow engine service. */
@SpringBootApplication(scanBasePackages = "io.fuseflow")
public class FuseFlowApplication {

  public static void main(String[] args) {
    SpringApplication.run(FuseFlowApplication.class, args);
  }
}
