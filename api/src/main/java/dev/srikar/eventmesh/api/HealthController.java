package dev.srikar.eventmesh.api;

import java.sql.SQLException;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class HealthController {
    private final DataSource source;
    HealthController(DataSource source) { this.source = source; }

    @GetMapping("/health/live")
    Map<String,String> live() { return Map.of("status", "UP"); }

    @GetMapping("/health/ready")
    ResponseEntity<Map<String,String>> ready() {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT lease_token FROM eventmesh_events WHERE false")) {
            statement.setQueryTimeout(2);
            try (var rows = statement.executeQuery()) {
                return ResponseEntity.ok(Map.of("status", "UP"));
            }
        } catch (SQLException error) {
            return ResponseEntity.status(503).body(Map.of("status", "DOWN"));
        }
    }
}
