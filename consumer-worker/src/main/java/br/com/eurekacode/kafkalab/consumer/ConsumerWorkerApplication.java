package br.com.eurekacode.kafkalab.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(scanBasePackages = "br.com.eurekacode.kafkalab")
@EntityScan(basePackages = "br.com.eurekacode.kafkalab.domain")
@EnableJpaRepositories(basePackages = "br.com.eurekacode.kafkalab.domain")
public class ConsumerWorkerApplication {

	public static void main(String[] args) {
		SpringApplication.run(ConsumerWorkerApplication.class, args);
	}
}
