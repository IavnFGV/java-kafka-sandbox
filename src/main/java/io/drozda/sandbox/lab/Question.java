package io.drozda.sandbox.lab;

import java.util.List;

/**
 * Design of a scenario for one of the 100 backlog questions, in the constructor's terms.
 * {@code blocks} lists what the learner may do; {@code needs} lists what the constructor lacks.
 */
public record Question(int n, String group, String title, String lab, String story, String think,
        List<Allowed> allow, String trap, String goal, String ask, String missing, String show, String aha,
        List<String> needs) {

    public Question {
        allow = LabDefinition.orEmpty(allow);
        needs = LabDefinition.orEmpty(needs);
    }

    public record Allowed(String block, String label) {
    }
}
