package br.com.eurekacode.kafkalab.domain;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxRepository extends JpaRepository<OutboxMessage, Long> {

	Optional<OutboxMessage> findByIdempotencyKey(String idempotencyKey);

	long countByStatus(OutboxStatus status);

	/**
	 * Reserva linhas PENDING livres ou com lease expirado.
	 * {@code FOR UPDATE SKIP LOCKED} evita dois publishers na mesma linha na mesma TX concorrente.
	 */
	@Query(value = """
			SELECT * FROM outbox o
			WHERE o.status = 'PENDING'
			  AND (o.claimed_at IS NULL OR o.claimed_at < :staleBefore)
			ORDER BY o.id
			LIMIT :batchSize
			FOR UPDATE SKIP LOCKED
			""", nativeQuery = true)
	List<OutboxMessage> lockNextPending(
			@Param("staleBefore") Instant staleBefore,
			@Param("batchSize") int batchSize);
}
