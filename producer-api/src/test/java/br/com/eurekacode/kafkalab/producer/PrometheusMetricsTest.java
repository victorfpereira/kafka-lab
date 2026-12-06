package br.com.eurekacode.kafkalab.producer;

import static org.assertj.core.api.Assertions.assertThat;

import br.com.eurekacode.kafkalab.dto.CompraRequest;
import br.com.eurekacode.kafkalab.producer.service.CompraProducerService;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Proxy de scrape Prometheus: registry + HTTP /actuator/prometheus após publish.
 * Não valida UI Grafana nem collector Jaeger real.
 */
@SpringBootTest(
		webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = {
				"management.endpoints.web.exposure.include=health,info,prometheus",
				"management.endpoint.prometheus.access=unrestricted",
				"management.prometheus.metrics.export.enabled=true"
		})
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class PrometheusMetricsTest {

	@Container
	@ServiceConnection(name = "redis")
	static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
			.withExposedPorts(6379);

	@Container
	@ServiceConnection
	static PostgreSQLContainer postgres = new PostgreSQLContainer(
			DockerImageName.parse("postgres:16-alpine"));

	@DynamicPropertySource
	static void kafkaProps(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
	}

	@LocalServerPort
	private int port;

	@Autowired
	private CompraProducerService compraProducerService;

	@Autowired
	private PrometheusMeterRegistry prometheusMeterRegistry;

	@Test
	void actuatorPrometheusExpoeMetricasMensageria() throws Exception {
		String key = "it-prom-" + UUID.randomUUID();
		compraProducerService.publicar(
				new CompraRequest(key, "SKU-PROM", 1, "cli-prom"),
				"corr-prom");

		String scraped = prometheusMeterRegistry.scrape();
		assertThat(scraped).contains("mensageria_producer_accepted");

		HttpClient client = HttpClient.newHttpClient();
		HttpResponse<String> response = client.send(
				HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus"))
						.GET()
						.build(),
				HttpResponse.BodyHandlers.ofString());

		assertThat(response.statusCode())
				.as("actuator index=%s", client.send(
						HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator")).GET().build(),
						HttpResponse.BodyHandlers.ofString()).body())
				.isEqualTo(200);
		assertThat(response.body()).contains("mensageria_");
	}
}
