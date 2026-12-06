package br.com.eurekacode.kafkalab.producer;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import br.com.eurekacode.kafkalab.kafka.KafkaConstants;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {
		"compra.criada", "compra.cancelada", "compra.dlq",
		"compra.topic.criada", "compra.topic.cancelada", "compra.fanout"
})
@Testcontainers(disabledWithoutDocker = true)
class CompraTopicFanoutDemoControllerTest {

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

	@Autowired
	private MockMvc mockMvc;

	@Test
	void demoTopicCriadaAceita() throws Exception {
		mockMvc.perform(post("/compras/demo/topic/criada")
						.header(KafkaConstants.CORRELATION_HEADER, "corr-demo-topic"))
				.andExpect(status().isAccepted())
				.andExpect(jsonPath("$.status").value("accepted"))
				.andExpect(jsonPath("$.compra.produtoId").value("SKU-TOPIC-1"));
	}

	@Test
	void demoTopicCanceladaAceita() throws Exception {
		mockMvc.perform(post("/compras/demo/topic/cancelada")
						.header(KafkaConstants.CORRELATION_HEADER, "corr-demo-cancelada"))
				.andExpect(status().isAccepted())
				.andExpect(jsonPath("$.status").value("accepted"))
				.andExpect(jsonPath("$.compra.produtoId").value("SKU-TOPIC-2"));
	}

	@Test
	void demoFanoutAceita() throws Exception {
		mockMvc.perform(post("/compras/demo/fanout")
						.header(KafkaConstants.CORRELATION_HEADER, "corr-demo-fanout"))
				.andExpect(status().isAccepted())
				.andExpect(jsonPath("$.status").value("accepted"))
				.andExpect(jsonPath("$.compra.produtoId").value("SKU-FANOUT"));
	}
}
