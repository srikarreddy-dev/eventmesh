package dev.srikar.eventmesh.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
final class ApiFilter extends OncePerRequestFilter {
    private final ApiIdentity identity;
    ApiFilter(ApiIdentity identity) { this.identity = identity; }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        response.setHeader("Cache-Control", "no-store");
        if (!path.equals("/health/live") && !path.equals("/health/ready")
                && !path.equals("/openapi.yaml") && !identity.accepts(request.getHeader("Authorization"))) {
            response.setHeader("WWW-Authenticate", "Bearer");
            reject(response, 401, "unauthorized");
            return;
        }
        if (request.getMethod().equals("POST")) {
            long length = request.getContentLengthLong();
            boolean bodylessReplay = path.matches("/v1/events/[0-9a-fA-F-]{36}/replay");
            if ((!bodylessReplay && length < 0) || request.getHeader("Transfer-Encoding") != null) {
                reject(response, 411, "content_length_required");
                return;
            }
            if (length > 1_000_000) {
                reject(response, 413, "request_too_large");
                return;
            }
        }
        chain.doFilter(request, response);
    }

    private static void reject(HttpServletResponse response, int status, String code) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        response.getWriter().write("{\"error\":\"" + code + "\"}");
    }
}
