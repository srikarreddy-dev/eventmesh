package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.PostgresEventStore;
import javax.sql.DataSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class EventMeshApplication {
    public static void main(String[] args) {
        SpringApplication.run(EventMeshApplication.class, args);
    }

    @Bean
    PostgresEventStore eventStore(DataSource source) {
        return new PostgresEventStore(source::getConnection);
    }
}
