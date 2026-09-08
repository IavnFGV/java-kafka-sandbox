package io.drozda.sandbox.technicallog;

import java.util.List;
import com.fasterxml.jackson.databind.JsonNode;

public record TechnicalLogResponse(long nextOffset, List<JsonNode> events) {
}
