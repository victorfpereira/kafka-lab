package br.com.eurekacode.kafkalab.consumer.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Proteção mínima do admin DLT: HTTP Basic com user/senha em YAML de lab.
 * Health/prometheus e o restante ficam abertos (**YAGNI** — sem OAuth/roles finas).
 */
@Configuration
public class AdminSecurityConfig {

	@Bean
	SecurityFilterChain adminSecurityFilterChain(HttpSecurity http) throws Exception {
		http.csrf(AbstractHttpConfigurer::disable)
				.sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
				.authorizeHttpRequests(auth -> auth
						.requestMatchers("/admin/**").authenticated()
						.anyRequest().permitAll())
				.httpBasic(Customizer.withDefaults());
		return http.build();
	}

	@Bean
	UserDetailsService adminUserDetailsService(
			@Value("${compra.admin.username:lab}") String username,
			@Value("${compra.admin.password:lab}") String password) {
		return new InMemoryUserDetailsManager(
				User.withUsername(username)
						.password("{noop}" + password)
						.roles("ADMIN")
						.build());
	}
}
