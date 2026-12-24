package io.drozda.sandbox.lab;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * Plays every lab on the real broker: the solution must solve it, every trap must not, and nothing is
 * solved before the learner acts. Files in block-checks prove blocks that no published lab uses yet.
 * A new lab is covered as soon as its YAML file appears.
 */
class LabPlaythroughTest {

    private static final String BOOTSTRAP = System.getProperty("lab.bootstrap", "host.docker.internal:9092");

    private final BlockLibrary blocks = new BlockLibrary();

    @TestFactory
    @Execution(ExecutionMode.CONCURRENT)
    Stream<DynamicTest> everyLab() throws IOException {
        String only = System.getProperty("lab.only", "");
        List<DynamicTest> tests = new ArrayList<>();
        List<LabDefinition> labs = new ArrayList<>(new LabCatalog(blocks).labs());
        for (var file : new PathMatchingResourcePatternResolver().getResources("classpath:block-checks/*.yml")) {
            LabDefinition check = LabCatalog.lab(file);
            assertEquals(List.of(), LabValidator.check(check, blocks), check.id());
            labs.add(check);
        }
        for (LabDefinition lab : labs) {
            if (!only.isEmpty() && !List.of(only.split(",")).contains(lab.id())) continue;
            tests.add(DynamicTest.dynamicTest(lab.id() + ": решение", () -> play(lab, lab.solution(), true)));
            lab.traps().forEach(trap -> tests.add(DynamicTest.dynamicTest(lab.id() + ": ловушка «" + trap.why() + "»",
                    () -> play(lab, trap.moves(), false))));
        }
        return tests.stream();
    }

    private void play(LabDefinition lab, List<LabDefinition.Move> moves, boolean solves) throws InterruptedException {
        LabSession session = new LabSession("t" + Long.toHexString(System.nanoTime()), lab, BOOTSTRAP, blocks);
        try {
            session.begin();
            await(session);
            assertTrue(session.ready(), () -> "мир не построился: " + journal(session));
            assertFalse(session.solved(), "задача решена до первого действия");
            assertTrue(session.hint() != null, "нет подсказки в начале");
            for (LabDefinition.Move move : moves) {
                session.act(move.action(), move.with());
                await(session);
            }
            assertEquals(solves, session.solved(), () -> "достигнуты цели " + session.achieved() + "\n" + journal(session));
        } finally {
            session.close();
        }
    }

    private static void await(LabSession session) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        while (session.running() != null && System.currentTimeMillis() < deadline) Thread.sleep(50);
        assertTrue(session.running() == null, "действие не закончилось за минуту");
    }

    private static String journal(LabSession session) {
        StringBuilder text = new StringBuilder();
        session.factsAfter(0).forEach(fact -> text.append(fact.atMs()).append(' ').append(fact.actor()).append(": ")
                .append(fact.text()).append('\n'));
        return text.toString();
    }
}
