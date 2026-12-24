package io.drozda.sandbox.lab;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

/** Loads labs and question designs. A broken description stops the application with a readable list. */
@Component
public class LabCatalog {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);

    private final List<LabDefinition> labs;
    private final List<Question> questions;

    public LabCatalog(BlockLibrary blocks) throws IOException {
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        this.labs = Arrays.stream(resolver.getResources("classpath:labs/*.yml")).map(LabCatalog::lab)
                .sorted(Comparator.comparingInt(LabDefinition::order)).toList();
        this.questions = Arrays.stream(resolver.getResources("classpath:labs/questions/*.yml"))
                .flatMap(file -> questions(file).stream()).sorted(Comparator.comparingInt(Question::n)).toList();
        StringBuilder problems = new StringBuilder();
        Set<String> ids = new HashSet<>();
        for (LabDefinition lab : labs) {
            if (!ids.add(lab.id())) problems.append("\n  повтор id ").append(lab.id());
            LabValidator.check(lab, blocks).forEach(text -> problems.append("\n  ").append(lab.id()).append(": ").append(text));
        }
        for (Question question : questions) {
            if (question.lab() != null && !ids.contains(question.lab())) {
                problems.append("\n  вопрос ").append(question.n()).append(": нет задачи ").append(question.lab());
            }
            if (question.lab() != null && ids.contains(question.lab()) && !lab(question.lab()).backlog().contains(question.n())) {
                problems.append("\n  вопрос ").append(question.n()).append(": задача ").append(question.lab()).append(" его не заявляет");
            }
            question.allow().stream().filter(item -> !blocks.has(item.block()) && question.needs().isEmpty()).forEach(item -> problems
                    .append("\n  вопрос ").append(question.n()).append(": нет блока ").append(item.block()));
        }
        if (!problems.isEmpty()) throw new IllegalStateException("Ошибки в описании задач:" + problems);
    }

    public List<LabDefinition> labs() {
        return labs;
    }

    public List<Question> questions() {
        return questions;
    }

    public LabDefinition lab(String id) {
        return labs.stream().filter(lab -> lab.id().equals(id)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Нет задачи " + id));
    }

    static LabDefinition lab(Resource file) {
        try (InputStream input = file.getInputStream()) {
            return YAML.readValue(input, LabDefinition.class);
        } catch (IOException exception) {
            throw new IllegalStateException("Не читается " + file.getFilename() + ": " + exception.getMessage(), exception);
        }
    }

    private static List<Question> questions(Resource file) {
        try (InputStream input = file.getInputStream()) {
            return YAML.readValue(input, new TypeReference<>() { });
        } catch (IOException exception) {
            throw new IllegalStateException("Не читается " + file.getFilename() + ": " + exception.getMessage(), exception);
        }
    }
}
