package com.example.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.stereotype.Service;
import jakarta.jms.Message;

// Solace OTel helpers:
import com.solace.opentelemetry.javaagent.jms.SolaceJmsW3CTextMapSetter;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
// import io.opentelemetry.context.propagation.TextMapSetter;
import io.opentelemetry.context.propagation.TextMapPropagator;

import java.util.List;
import java.util.Map;

@Service
public class DbPublisherService {
    private final JdbcTemplate jdbc;
    private final JmsTemplate jmsTemplate;
    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${app.queue.name}")
    private String queueName;

    public DbPublisherService(JdbcTemplate jdbc, JmsTemplate jmsTemplate) {
        this.jdbc = jdbc;
        this.jmsTemplate = jmsTemplate;
        this.jmsTemplate.setPubSubDomain(false);
    }

    // ---- OTel API bits (no SDK) ----
    private static final Tracer TRACER =
    GlobalOpenTelemetry.get().getTracer("poc.solace.jms");

    // // Inject W3C headers into JMS message properties
    // private static final TextMapSetter<Message> JMS_SETTER = (msg, key, value) -> {
    //     try { if (msg != null && key != null && value != null) msg.setStringProperty(key, value); }
    //     catch (Exception ignore) {}
    // };

    public int publishAllItems() throws Exception {
      List<Map<String,Object>> rows =
          jdbc.queryForList("SELECT * FROM sample_table");
  
      final TextMapPropagator propagator =
          GlobalOpenTelemetry.get().getPropagators().getTextMapPropagator();
      final SolaceJmsW3CTextMapSetter setter = new SolaceJmsW3CTextMapSetter();
  
      for (Map<String,Object> row : rows) {
        String json = mapper.writeValueAsString(row);
  
        // Create PRODUCER/CLIENT span with messaging attrs
        Span sendSpan = TRACER.spanBuilder("solace publish")
            .setSpanKind(SpanKind.PRODUCER) // Solace docs show CLIENT; PRODUCER is also valid per OTel messaging
            .setAttribute("messaging.system", "solace")
            .setAttribute("messaging.destination.name", queueName)
            .setAttribute("current.method","publishAllItems")
            .setAttribute("current.instrumentation","solace.library")
            .startSpan();
  
        try (Scope scope = sendSpan.makeCurrent()) {
          // inject W3C context into JMS message *before* sending
          jmsTemplate.convertAndSend(queueName, json, (Message msg) -> {
            propagator.inject(Context.current(), msg, setter);
            return msg;
          });
        } catch (Exception e) {
          sendSpan.recordException(e);
          sendSpan.setStatus(StatusCode.ERROR, e.getMessage());
          throw e;
        } finally {
          sendSpan.end(); // exporter sends after end()
        }
      }
      return rows.size();
    }

    // public int publishAllItems() throws Exception {
    // List<Map<String,Object>> rows = jdbc.queryForList("SELECT * FROM sample_table");
    // for (Map<String,Object> row : rows) {
    //     String json = mapper.writeValueAsString(row);
    //     jmsTemplate.convertAndSend(queueName, json);
    // }
    // return rows.size();
    // }
}
