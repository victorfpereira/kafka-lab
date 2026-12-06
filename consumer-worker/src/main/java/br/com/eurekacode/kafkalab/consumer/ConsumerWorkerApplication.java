package br.com.eurekacode.kafkalab.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.kafkalab")
public class ConsumerWorkerApplication {

	public static void main(String[] args) {
		SpringApplication.run(ConsumerWorkerApplication.class, args);
	}
}
