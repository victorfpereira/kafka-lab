package br.com.eurekacode.kafkalab.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.kafkalab")
@EntityScan(basePackages = "br.com.eurekacode.kafkalab.domain")
@EnableJpaRepositories(basePackages = "br.com.eurekacode.kafkalab.domain")
@EnableScheduling
public class ProducerApiApplication {

	public static void main(String[] args) {
		SpringApplication.run(ProducerApiApplication.class, args);
	}
}
