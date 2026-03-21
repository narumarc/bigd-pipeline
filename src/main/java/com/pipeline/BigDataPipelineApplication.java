package com.pipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = "com.pipeline")
public class BigDataPipelineApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(BigDataPipelineApplication.class, args);
    }
}