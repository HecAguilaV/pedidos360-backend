package com.pedidos360.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * Adds semantic API version headers to versioned REST responses for API Gateway traceability.
 */
@Component
public class ApiVersionFilter extends OncePerRequestFilter {

    @Value("${pedidos360.api.semantic-version:1.0.0}")
    private String semanticVersion;

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        response.setHeader("X-API-Version", semanticVersion);
        filterChain.doFilter(request, response);
    }
}
