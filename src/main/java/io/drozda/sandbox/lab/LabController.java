package io.drozda.sandbox.lab;

import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/labs")
public class LabController {

    private final LabCatalog catalog;
    private final LabService service;
    private final BlockLibrary blocks;

    public LabController(LabCatalog catalog, LabService service, BlockLibrary blocks) {
        this.catalog = catalog;
        this.service = service;
        this.blocks = blocks;
    }

    @GetMapping
    public List<Map<String, Object>> labs() {
        return catalog.labs().stream().map(service::describe).toList();
    }

    @GetMapping("/questions")
    public Map<String, Object> questions() {
        return Map.of("questions", catalog.questions(), "blocks", blocks.all().stream().map(BlockLibrary.Block::name).toList());
    }

    @GetMapping("/blocks")
    public Map<String, Object> blocks() {
        return Map.of("blocks", blocks.all().stream().map(block -> Map.of("name", block.name(), "family", block.family(),
                "title", block.title(), "about", block.about(), "params", block.params(),
                "usedBy", catalog.labs().stream().filter(lab -> uses(lab, block.name())).map(LabDefinition::title).toList())).toList(),
                "metrics", new java.util.TreeMap<>(Metrics.CATALOG));
    }

    private static boolean uses(LabDefinition lab, String block) {
        return lab.world().setup().stream().anyMatch(step -> step.containsKey(block))
                || lab.actions().stream().flatMap(action -> action.run().stream()).anyMatch(step -> step.containsKey(block));
    }

    @PostMapping("/{labId}/sessions")
    public Map<String, Object> open(@PathVariable String labId) {
        return service.view(service.open(labId), 0);
    }

    @GetMapping("/sessions/{id}")
    public Map<String, Object> state(@PathVariable String id, @RequestParam(defaultValue = "0") long after) {
        return service.view(service.session(id), after);
    }

    @PostMapping("/sessions/{id}/actions/{action}")
    public ResponseEntity<Void> act(@PathVariable String id, @PathVariable String action,
            @RequestBody(required = false) Map<String, String> choices) {
        service.session(id).act(action, choices == null ? Map.of() : choices);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/sessions/{id}/steps/{step}/answer")
    public ResponseEntity<Void> answer(@PathVariable String id, @PathVariable String step, @RequestBody Map<String, String> body) {
        service.session(id).answer(step, body.get("choice"));
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/sessions/{id}/steps/{step}/next")
    public ResponseEntity<Void> next(@PathVariable String id, @PathVariable String step) {
        service.session(id).nextStep(step);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/sessions/{id}/prediction")
    public ResponseEntity<Void> predict(@PathVariable String id, @RequestBody Map<String, String> body) {
        service.session(id).predict(body.get("choice"));
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/sessions/{id}/hints/{level}")
    public Map<String, Object> hint(@PathVariable String id, @PathVariable String level) {
        return service.hint(service.session(id), level);
    }

    @DeleteMapping("/sessions/{id}")
    public ResponseEntity<Void> close(@PathVariable String id) {
        service.close(id);
        return ResponseEntity.noContent().build();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Map<String, String>> notFound(IllegalArgumentException exception) {
        return ResponseEntity.badRequest().body(Map.of("message", String.valueOf(exception.getMessage())));
    }

    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<Map<String, String>> busy(IllegalStateException exception) {
        return ResponseEntity.status(409).body(Map.of("message", String.valueOf(exception.getMessage())));
    }
}
