package br.com.eurekacode.kafkalab.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.kafkalab")
public class ProducerApiApplication {

	public static void main(String[] args) {
		SpringApplication.run(ProducerApiApplication.class, args);
	}
}
