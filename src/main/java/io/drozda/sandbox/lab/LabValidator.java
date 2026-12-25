package io.drozda.sandbox.lab;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Finds mistakes in a lab description before a learner does. */
final class LabValidator {

    private final LabDefinition lab;
    private final BlockLibrary blocks;
    private final List<String> problems = new ArrayList<>();
    private final Map<String, Set<String>> names = new LinkedHashMap<>();

    private LabValidator(LabDefinition lab, BlockLibrary blocks) {
        this.lab = lab;
        this.blocks = blocks;
    }

    static List<String> check(LabDefinition lab, BlockLibrary blocks) {
        LabValidator validator = new LabValidator(lab, blocks);
        validator.run();
        return validator.problems;
    }

    private void run() {
        Map<String, String> texts = new LinkedHashMap<>();
        texts.put("id", lab.id());
        texts.put("title", lab.title());
        texts.put("problem", lab.problem());
        texts.put("task", lab.task());
        texts.put("debrief", lab.debrief());
        texts.put("interview", lab.interview());
        texts.put("code", lab.code());
        texts.forEach((name, text) -> require(text != null && !text.isBlank(), "нет поля " + name));
        if (lab.world() == null) {
            problems.add("нет поля world");
            return;
        }
        names.put("topic", ids(lab.world().topics().stream().map(LabDefinition.TopicDef::id).toList(), "топик"));
        names.put("producer", ids(lab.world().producers().stream().map(LabDefinition.ProducerDef::id).toList(), "продюсер"));
        names.put("consumer", ids(lab.world().consumers().stream().map(LabDefinition.ConsumerDef::id).toList(), "консьюмер"));
        names.put("group", lab.world().consumers().stream().map(LabDefinition.ConsumerDef::group).collect(Collectors.toSet()));
        Set<String> clients = new HashSet<>(names.get("producer"));
        clients.addAll(names.get("consumer"));
        names.put("client", clients);
        lab.world().consumers().forEach(item -> {
            require(!item.topics().isEmpty(), "консьюмер " + item.id() + " ничего не читает");
            item.topics().forEach(topic -> known("topic", topic, "консьюмер " + item.id()));
        });
        names.put("service", ids(lab.world().services().stream().map(LabDefinition.ServiceDef::id).toList(), "сервис"));
        steps(lab.world().setup(), Map.of(), "setup");

        Set<String> actions = ids(lab.actions().stream().map(LabDefinition.ActionDef::id).toList(), "действие");
        require(!lab.steps().isEmpty() || lab.actions().size() >= 2, "выбор из одного действия не заставляет думать");
        lab.actions().forEach(action -> {
            require(action.why() != null && !action.why().isBlank(), "у действия " + action.id() + " нет пояснения why");
            steps(action.run(), firstChoices(action), "действие " + action.id());
            for (LabDefinition.Ask ask : action.ask()) {
                for (LabDefinition.Option option : ask.options()) {
                    Map<String, String> values = firstChoices(action);
                    values.put(ask.param(), option.value());
                    steps(action.run(), values, "действие " + action.id() + " при " + ask.param() + "=" + option.value());
                }
            }
        });

        if (!lab.steps().isEmpty()) {
            story(actions);
            return;
        }
        ids(lab.goals().stream().map(LabDefinition.Goal::id).toList(), "цель");
        require(!lab.goals().isEmpty(), "нет целей");
        lab.goals().forEach(goal -> checks(goal.check(), actions, "цель " + goal.id(), true));
        require(!lab.hints().isEmpty() && lab.hints().get(lab.hints().size() - 1).when().isEmpty(),
                "последняя подсказка должна подходить всегда (без when)");
        lab.hints().forEach(hint -> {
            checks(hint.when(), actions, "подсказка", false);
            require(hint.ask() != null && hint.missing() != null && hint.show() != null, "в подсказке нужны ask, missing и show");
        });
        require(!lab.solution().isEmpty(), "нет решения");
        moves(lab.solution(), "решение");
        lab.traps().forEach(trap -> moves(trap.moves(), "ловушка"));
        if (lab.prediction() != null) {
            checks(lab.prediction().after(), actions, "прогноз", true);
            require(lab.prediction().options().stream().anyMatch(option -> option.value().equals(lab.prediction().answer())),
                    "ответа на прогноз нет среди вариантов");
        }
    }

    private void story(Set<String> actions) {
        ids(lab.steps().stream().map(LabDefinition.Step::id).toList(), "шаг");
        Set<String> visible = new HashSet<>(names.get("client"));
        visible.addAll(names.get("topic"));
        visible.addAll(names.get("service"));
        for (LabDefinition.Step step : lab.steps()) {
            String where = "шаг " + step.id();
            require(step.title() != null && step.story() != null && step.question() != null && step.explain() != null,
                    where + ": нужны title, story, question и explain");
            require(step.hint() != null && step.hint().ask() != null && step.hint().missing() != null && step.hint().show() != null,
                    where + ": в подсказке нужны ask, missing и show");
            ids(step.options().stream().map(LabDefinition.StepOption::value).toList(), where + ": вариант");
            require(step.options().stream().anyMatch(option -> option.value().equals(step.answer())), where + ": ответа нет среди вариантов");
            step.show().forEach(name -> require(visible.contains(name), where + ": нечего показать: " + name));
            files(step.files(), where);
            files(step.after(), where);
            for (LabDefinition.StepOption option : step.options()) {
                files(option.files(), where);
                String action = option.action() == null ? step.action() : option.action();
                require(option.value().equals(step.answer()) || option.reply() != null, where + ": у варианта " + option.value() + " нет ответа reply");
                if (action == null || action.equals("none")) continue;
                require(actions.contains(action), where + ": нет действия " + action);
                checks(option.check().isEmpty() ? step.check() : option.check(), actions, where, true);
            }
        }
    }

    /** A settings file must not promise what the running client does not have. */
    private void files(List<ConfigFile> files, String where) {
        for (ConfigFile file : files) {
            String place = where + ", файл " + file.name();
            if (file.name() == null || file.text() == null || file.text().lines().anyMatch(line -> !line.matches("[=+-] .*"))) {
                problems.add(place + ": каждая строка начинается с «= », «+ » или «- »");
                continue;
            }
            if (file.of() == null) continue;
            Map<String, Object> real = new LinkedHashMap<>();
            lab.world().producers().stream().filter(item -> item.id().equals(file.of())).forEach(item -> real.putAll(item.config()));
            lab.world().topics().stream().filter(item -> item.id().equals(file.of())).forEach(item -> real.putAll(item.config()));
            lab.world().consumers().stream().filter(item -> item.id().equals(file.of())).forEach(item -> {
                real.putAll(item.config());
                real.put("group.id", item.group());
            });
            file.kafkaSettings().forEach((name, value) -> require(value.equals(String.valueOf(real.get(name))),
                    place + ": " + name + " = " + value + ", а на деле " + real.get(name)));
        }
    }

    private void steps(List<Map<String, Map<String, Object>>> steps, Map<String, String> values, String where) {
        for (Map<String, Map<String, Object>> step : steps) {
            step.forEach((name, raw) -> {
                if (!blocks.has(name)) {
                    problems.add(where + ": нет блока " + name);
                    return;
                }
                Args args = new Args(Templates.fill(raw, values));
                List<BlockLibrary.Param> params = blocks.block(name).params();
                Set<String> allowed = params.stream().map(BlockLibrary.Param::name).collect(Collectors.toSet());
                args.values().keySet().stream().filter(key -> !allowed.contains(key))
                        .forEach(key -> problems.add(where + ": у блока " + name + " нет параметра " + key));
                for (BlockLibrary.Param param : params) {
                    if (!args.has(param.name())) {
                        require(!param.required(), where + ": блоку " + name + " нужен параметр " + param.name());
                    } else if (names.containsKey(param.kind())) {
                        args.list(param.name()).forEach(value -> known(param.kind(), value, where));
                    }
                }
                require(!args.values().toString().contains("${"), where + ": не подставлен параметр в " + args.values());
            });
        }
    }

    private void checks(List<Map<String, Object>> checks, Set<String> actions, String where, boolean required) {
        require(!required || !checks.isEmpty(), where + ": нет проверки");
        for (Map<String, Object> raw : checks) {
            Args check = new Args(raw);
            String metric = check.text("metric", "?");
            require(Metrics.CATALOG.containsKey(metric), where + ": нет метрики " + metric);
            require(check.has("eq") || check.has("min") || check.has("max"), where + ": нет eq, min или max");
            raw.keySet().stream().filter(key -> !Set.of("metric", "of", "key", "type", "topic", "actor", "eq", "min", "max").contains(key))
                    .forEach(key -> problems.add(where + ": непонятное поле " + key));
            String family = metric.contains(".") ? metric.substring(0, metric.indexOf('.')) : metric;
            if (family.equals("action")) require(actions.contains(check.text("of")), where + ": нет действия " + check.text("of"));
            else if (Set.of("topic", "consumer", "group", "producer", "service").contains(family)) known(family, check.text("of"), where);
            if (check.has("topic")) known("topic", check.text("topic"), where);
        }
    }

    private void moves(List<LabDefinition.Move> moves, String where) {
        for (LabDefinition.Move move : moves) {
            LabDefinition.ActionDef action = lab.actions().stream().filter(item -> item.id().equals(move.action())).findFirst().orElse(null);
            if (action == null) {
                problems.add(where + ": нет действия " + move.action());
                continue;
            }
            for (LabDefinition.Ask ask : action.ask()) {
                require(ask.options().stream().anyMatch(option -> option.value().equals(move.with().get(ask.param()))),
                        where + ": для " + move.action() + " не выбран " + ask.param());
            }
        }
    }

    private static Map<String, String> firstChoices(LabDefinition.ActionDef action) {
        Map<String, String> values = new LinkedHashMap<>();
        action.ask().stream().filter(ask -> !ask.options().isEmpty()).forEach(ask -> values.put(ask.param(), ask.options().get(0).value()));
        return values;
    }

    private Set<String> ids(List<String> values, String kind) {
        Set<String> unique = new HashSet<>();
        values.forEach(value -> require(value != null && unique.add(value), kind + " без id или с повтором: " + value));
        return unique;
    }

    private void known(String kind, String name, String where) {
        require(names.get(kind).contains(name), where + ": нет такого имени (" + kind + "): " + name);
    }

    private void require(boolean condition, String problem) {
        if (!condition) problems.add(problem);
    }
}
