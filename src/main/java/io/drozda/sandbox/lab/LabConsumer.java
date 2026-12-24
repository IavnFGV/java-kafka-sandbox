package io.drozda.sandbox.lab;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.core.JsonProcessingException;

/** One application instance: a real KafkaConsumer whose processing policy is described by the lab. */
final class LabConsumer {

    enum Status { STOPPED, JOINING, RUNNING, PAUSED, CRASHED, FAILED }

    /** Outcomes: OK, DUPLICATE (rejected by the database), SKIPPED, DLT, RETRY_TOPIC or null while unfinished. */
    record Handled(String topic, int partition, long offset, String key, String eventId, int seq, String type,
            String outcome, long atMs) {
    }

    private static final String ATTEMPT_HEADER = "lab-attempt";

    final LabDefinition.ConsumerDef def;
    private final LabSession session;
    private final Map<String, Object> config;
    private final Map<String, Object> behavior;
    private final List<Handled> handled = new ArrayList<>();
    private final Map<String, Integer> failuresByEvent = new ConcurrentHashMap<>();
    private volatile Worker worker;
    private volatile Status status = Status.STOPPED;
    private volatile String crashPoint;
    private volatile int crashAfterRecords;
    private final java.util.concurrent.atomic.AtomicInteger revokedPartitions = new java.util.concurrent.atomic.AtomicInteger();

    LabConsumer(LabSession session, LabDefinition.ConsumerDef def) {
        this.session = session;
        this.def = def;
        this.config = new HashMap<>(def.config());
        this.behavior = new LinkedHashMap<>(def.behavior());
    }

    synchronized void start() {
        if (live()) return;
        status = Status.JOINING;
        worker = new Worker(new Args(Map.copyOf(behavior)));
        worker.thread.start();
        session.fact("STARTED", def.id(), "запущен, просится в группу «" + def.group() + "»");
    }

    synchronized void stop() {
        Worker current = worker;
        if (!live() || current == null) return;
        current.running = false;
        join(current, 6000);
        status = Status.STOPPED;
        session.fact("STOPPED", def.id(), config.containsKey("group.instance.id")
                ? "остановлен; место в группе держит постоянное имя, пока не истечёт session.timeout.ms"
                : "штатно остановлен: попрощался с группой");
    }

    /** Pulls the cable: the broker only learns about the loss when the session timeout expires. */
    synchronized void crash() {
        Worker current = worker;
        if (!live() || current == null) return;
        current.die();
        join(current, 3000);
    }

    void armCrash(String point, int record) {
        crashPoint = point;
        crashAfterRecords = record;
    }

    void pause(boolean value) {
        if (worker == null || !live()) return;
        Worker active = worker;
        active.pauseRequested = value;
        // Between two polls the request is applied within 100 ms; a record already taken is finished first.
        for (int i = 0; i < 60 && active.pauseApplied != value && live(); i++) session.pause(50);
        status = value ? Status.PAUSED : Status.RUNNING;
        session.fact("PAUSED", def.id(), value
                ? "чтение на паузе: участник в группе, но новые записи не берёт" : "чтение продолжено");
    }

    synchronized void reconfigure(Map<String, Object> newConfig, Map<String, Object> newBehavior) {
        boolean restart = live();
        if (restart) stop();
        config.putAll(newConfig);
        behavior.putAll(newBehavior);
        if (restart) start();
    }

    /** Ends the client without journal noise when the whole session goes away. */
    void dispose() {
        Worker current = worker;
        if (current == null) return;
        current.running = false;
        join(current, 1500);
        current.link.close();
    }

    boolean live() {
        return status == Status.JOINING || status == Status.RUNNING || status == Status.PAUSED;
    }

    Status status() {
        return status;
    }

    NetworkLink link() {
        return worker == null ? null : worker.link;
    }

    Map<String, Object> settings() {
        Map<String, Object> all = new LinkedHashMap<>(behavior);
        all.putAll(config);
        return all;
    }

    int revokedPartitions() {
        return revokedPartitions.get();
    }

    boolean joined() {
        return worker != null && worker.assignedOnce;
    }

    Set<TopicPartition> partitions() {
        return live() && worker != null ? Set.copyOf(worker.assigned) : Set.of();
    }

    /** In the middle of a record and not in an endless retry. */
    boolean working() {
        Worker active = worker;
        return live() && active != null && active.busy && !active.stuck;
    }

    boolean caughtUp(Map<TopicPartition, Long> ends) {
        Worker current = worker;
        if (current == null || status == Status.PAUSED) return true;
        if (current.stuck) return true;
        return !current.busy && current.assigned.stream()
                .allMatch(tp -> current.positions.getOrDefault(tp, -1L) >= ends.getOrDefault(tp, 0L));
    }

    List<Handled> handled() {
        synchronized (handled) {
            return List.copyOf(handled);
        }
    }

    private void join(Worker target, long ms) {
        if (Thread.currentThread() == target.thread) return;
        try {
            target.thread.join(ms);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class Died extends RuntimeException {
        Died() {
            super(null, null, false, false);
        }
    }

    private static final class PermanentFailure extends RuntimeException {
        PermanentFailure(String message) {
            super(message);
        }
    }

    private final class Worker implements ConsumerRebalanceListener {

        private final Args rules;
        private final NetworkLink link;
        private final Thread thread = new Thread(this::run, "lab-consumer-" + def.id());
        private final Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();
        private final Map<TopicPartition, Long> positions = new ConcurrentHashMap<>();
        private final Set<TopicPartition> appliedPause = ConcurrentHashMap.newKeySet();
        private volatile boolean running = true;
        private volatile boolean dead;
        private volatile boolean busy;
        private volatile boolean stuck;
        private volatile boolean assignedOnce;
        private volatile boolean pauseRequested;
        private volatile boolean pauseApplied;
        private KafkaConsumer<String, String> consumer;
        private KafkaProducer<String, String> producer;

        Worker(Args rules) {
            this.rules = rules;
            this.link = session.newLink(def.id());
            thread.setDaemon(true);
        }

        void die() {
            dead = true;
            running = false;
            link.down(true);
            status = Status.CRASHED;
            assigned.clear();
            session.fact("CRASHED", def.id(), "процесс убит: связь пропала, с группой не попрощался", "bad");
        }

        private String commitMode() {
            return rules.text("commit", "after");
        }

        private boolean transactional() {
            return rules.flag("transactional", false);
        }

        private void run() {
            try {
                consumer = new KafkaConsumer<>(session.consumerConfig(def, config, commitMode(), link),
                        new org.apache.kafka.common.serialization.StringDeserializer(),
                        new LabDeserializer(rules.text("deserializer", "tolerant").equals("throwing")));
                consumer.subscribe(def.topics().stream().map(session::physical).toList(), this);
                while (running) pollOnce();
            } catch (Died expected) {
                // The journal entry was written when the cable was pulled.
            } catch (RuntimeException exception) {
                if (!dead) {
                    status = Status.FAILED;
                    assigned.clear();
                    session.fact("FAILED", def.id(), "остановлен ошибкой: " + brief(exception), "bad");
                }
            } finally {
                Duration goodbye = dead ? Duration.ZERO : Duration.ofSeconds(3);
                quietly(() -> { if (consumer != null) consumer.close(goodbye); });
                quietly(() -> { if (producer != null) producer.close(goodbye); });
                assigned.clear();
                link.close();
            }
        }

        private void pollOnce() {
            boolean wanted = pauseRequested;
            applyPause(wanted);
            Iterable<ConsumerRecord<String, String>> records;
            try {
                records = consumer.poll(Duration.ofMillis(100));
            } catch (RecordDeserializationException exception) {
                if (!stuck) {
                    session.fact("STUCK", def.id(), "poll() падает на " + place(exception.topicPartition(), exception.offset())
                            + ": байты не разобрать. Позиция не двигается, каждый новый poll() падает там же", "bad");
                }
                stuck = true;
                sleep(300);
                return;
            }
            for (ConsumerRecord<String, String> record : records) {
                if (!running) break;
                busy = true;
                handle(record);
                stuck = false;
                positions.put(tp(record), record.offset() + 1);
            }
            busy = false;
            if (!running) return;
            for (TopicPartition tp : consumer.assignment()) {
                positions.put(tp, consumer.position(tp));
            }
        }

        private void applyPause(boolean wanted) {
            if (wanted) {
                consumer.pause(consumer.assignment());
                appliedPause.addAll(consumer.assignment());
            } else if (!appliedPause.isEmpty()) {
                appliedPause.retainAll(consumer.assignment());
                consumer.resume(appliedPause);
                appliedPause.clear();
            }
            pauseApplied = wanted;
        }

        private void handle(ConsumerRecord<String, String> record) {
            waitForDelay(record);
            if (commitMode().equals("before")) commit(record);
            crashIf("before-processing");
            int attempts = rules.number("attempts", 1);
            long backoff = rules.number("backoffMs", 300);
            for (int attempt = 1; running; attempt++) {
                try {
                    LabEvent event = decode(record);
                    session.fact("RECEIVED", def.id(), "взял " + event.type() + " · " + key(event.key()) + " из "
                            + place(tp(record), record.offset()) + (attempt > 1 ? " · попытка " + attempt : ""));
                    String outcome = transactional() ? processInTransaction(record, event) : process(event);
                    remember(record, event, outcome);
                    crashIf("after-processing");
                    if (commitMode().equals("after") && !transactional()) commit(record);
                    crashIf("after-commit");
                    return;
                } catch (Died | KafkaException exception) {
                    throw exception;
                } catch (RuntimeException exception) {
                    boolean permanent = exception instanceof PermanentFailure && rules.flag("classify", false);
                    if (!permanent && (attempts == 0 || attempt < attempts)) {
                        stuck = attempts == 0 && attempt >= 3;
                        session.fact("RETRY", def.id(), "ошибка: " + exception.getMessage() + ". Повтор через "
                                + backoff + " мс, раздел ждёт", "warn");
                        sleep(backoff);
                        backoff = Math.round(backoff * Double.parseDouble(rules.text("backoffMultiplier", "1")));
                        continue;
                    }
                    giveUp(record, exception);
                    return;
                }
            }
        }

        private LabEvent decode(ConsumerRecord<String, String> record) {
            try {
                LabEvent event = LabEvent.read(record);
                for (String field : rules.list("require")) {
                    if (event.payload().get(field) == null) {
                        throw new PermanentFailure("нет обязательного поля «" + field + "»");
                    }
                }
                if (rules.has("known")) {
                    List<String> known = rules.list("known");
                    event.payload().keySet().stream()
                            .filter(field -> !Set.of("id", "key", "seq", "type", "amount").contains(field))
                            .filter(field -> !known.contains(field)).findFirst().ifPresent(field -> {
                                throw new PermanentFailure("неизвестное поле «" + field + "»");
                            });
                }
                return event;
            } catch (JsonProcessingException exception) {
                throw new PermanentFailure("это не JSON");
            }
        }

        private String process(LabEvent event) {
            work(event);
            String outcome = "OK";
            if (rules.flag("writesDb", false)
                    && !session.database().apply(def.group(), event, rules.flag("unique", false))) {
                outcome = "DUPLICATE";
                session.fact("DUPLICATE", def.id(), "база отклонила повтор события " + event.id(), "good");
            }
            for (ProducerRecord<String, String> output : outputs(event)) {
                await(producer().send(output));
                session.fact("EMITTED", def.id(), "отправил ответное событие в " + session.logical(output.topic()));
            }
            return outcome;
        }

        private String processInTransaction(ConsumerRecord<String, String> record, LabEvent event) {
            KafkaProducer<String, String> tx = producer();
            tx.beginTransaction();
            String outcome;
            try {
                work(event);
                outcome = "OK";
                if (rules.flag("writesDb", false)
                        && !session.database().apply(def.group(), event, rules.flag("unique", false))) {
                    outcome = "DUPLICATE";
                }
                for (ProducerRecord<String, String> output : outputs(event)) await(tx.send(output));
                crashIf("inside-transaction");
                tx.sendOffsetsToTransaction(offset(record), consumer.groupMetadata());
                tx.commitTransaction();
            } catch (Died | org.apache.kafka.common.errors.ProducerFencedException exception) {
                throw exception;
            } catch (RuntimeException exception) {
                tx.abortTransaction();
                throw exception;
            }
            session.fact("TX", def.id(), "транзакция: результат и offset " + (record.offset() + 1) + " записаны вместе", "good");
            return outcome;
        }

        private void work(LabEvent event) {
            Object special = rules.map("slowKeys").get(String.valueOf(event.key()));
            sleep(special != null ? Long.parseLong(String.valueOf(special)) : rules.number("processingMs", 60));
            if (event.poison()) throw new PermanentFailure("событие " + event.id() + " обработать нельзя");
            if (event.flaky() > 0 && failuresByEvent.merge(event.id(), 1, Integer::sum) <= event.flaky()) {
                throw new LabDatabase.TemporaryFailure("временный сбой на событии " + event.id());
            }
        }

        private List<ProducerRecord<String, String>> outputs(LabEvent event) {
            List<ProducerRecord<String, String>> result = new ArrayList<>();
            for (Map.Entry<String, Object> rule : rules.map("emit").entrySet()) {
                if (!rule.getKey().equals(event.type()) && !rule.getKey().equals("*")) continue;
                String[] target = String.valueOf(rule.getValue()).split(":");
                // The id is derived from the input, as a real service does to keep retries recognisable.
                LabEvent next = event.withType(event.id() + "/" + target[1], target[1]);
                result.add(new ProducerRecord<>(session.physical(target[0]), next.key(), next.toJson()));
            }
            return result;
        }

        private void giveUp(ConsumerRecord<String, String> record, RuntimeException cause) {
            String decision = rules.text("giveUp", "stop");
            LabEvent event = describe(record);
            if (decision.equals("stop")) {
                running = false;
                status = Status.FAILED;
                session.fact("FAILED", def.id(), "остановлен на " + place(tp(record), record.offset()) + ": "
                        + cause.getMessage() + ". Offset не сдвинут", "bad");
                return;
            }
            String outcome = "SKIPPED";
            if (!decision.equals("skip")) {
                boolean dlt = decision.equals("dlt");
                String target = rules.text(dlt ? "dlt" : "retryTopic");
                ProducerRecord<String, String> copy = new ProducerRecord<>(session.physical(target), record.key(), record.value());
                copy.headers().add(ATTEMPT_HEADER, String.valueOf(attempt(record) + 1).getBytes(StandardCharsets.UTF_8));
                copy.headers().add("lab-error", String.valueOf(cause.getMessage()).getBytes(StandardCharsets.UTF_8));
                if (transactional()) throw cause;
                await(producer().send(copy));
                outcome = dlt ? "DLT" : "RETRY_TOPIC";
                session.fact(outcome, def.id(), "переложил " + event.id() + " в «" + target + "»: " + cause.getMessage(), "warn");
            } else {
                session.fact("SKIPPED", def.id(), "пропустил " + event.id() + ": " + cause.getMessage(), "warn");
            }
            remember(record, event, outcome);
            if (!commitMode().equals("auto") && !commitMode().equals("none")) commit(record);
        }

        private LabEvent describe(ConsumerRecord<String, String> record) {
            try {
                return LabEvent.read(record);
            } catch (JsonProcessingException exception) {
                return new LabEvent(LabSession.rawId(record.partition(), record.offset()), record.key(), 0, "???", 0,
                        true, 0, Map.of());
            }
        }

        private void waitForDelay(ConsumerRecord<String, String> record) {
            long readyAt = record.timestamp() + rules.number("delayMs", 0);
            sleep(readyAt - System.currentTimeMillis());
        }

        private void commit(ConsumerRecord<String, String> record) {
            try {
                consumer.commitSync(offset(record));
                session.fact("COMMIT", def.id(), "commit " + place(tp(record), record.offset() + 1));
            } catch (CommitFailedException | RebalanceInProgressException exception) {
                session.fact("COMMIT_REJECTED", def.id(), "commit отклонён: раздел уже отдан другому участнику", "bad");
            }
        }

        private Map<TopicPartition, OffsetAndMetadata> offset(ConsumerRecord<String, String> record) {
            return Map.of(tp(record), new OffsetAndMetadata(record.offset() + 1));
        }

        private void crashIf(String point) {
            boolean between = "between-steps".equals(crashPoint)
                    && point.equals(commitMode().equals("before") ? "before-processing" : "after-processing");
            if ((!between && !point.equals(crashPoint)) || --crashAfterRecords > 0) return;
            crashPoint = null;
            die();
            throw new Died();
        }

        private KafkaProducer<String, String> producer() {
            if (producer == null) {
                Map<String, Object> settings = session.producerConfig(def.id(), Map.of(), link);
                if (transactional()) {
                    settings.put("transactional.id", session.scoped(def.id()));
                    settings.put("transaction.timeout.ms", 10_000);
                }
                producer = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer());
                if (transactional()) producer.initTransactions();
            }
            return producer;
        }

        private void remember(ConsumerRecord<String, String> record, LabEvent event, String outcome) {
            synchronized (handled) {
                handled.add(new Handled(session.logical(record.topic()), record.partition(), record.offset(), event.key(),
                        event.id(), event.seq(), event.type(), outcome, session.elapsed()));
            }
            if (outcome.equals("OK")) {
                session.fact("PROCESSED", def.id(), "обработал " + event.type() + " · " + key(event.key()), "good");
            }
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
            assigned.removeAll(revoked);
            if (!revoked.isEmpty() && running) {
                revokedPartitions.addAndGet(revoked.size());
                session.fact("REVOKED", def.id(), "отдал разделы " + numbers(revoked), "warn");
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> lost) {
            assigned.removeAll(lost);
            if (running) {
                session.fact("REVOKED", def.id(), "потерял разделы " + numbers(lost) + ": группа исключила участника", "bad");
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> added) {
            assigned.addAll(added);
            assignedOnce = true;
            if (status == Status.JOINING) status = Status.RUNNING;
            session.fact("ASSIGNED", def.id(), assigned.isEmpty()
                    ? "в группе, но свободных разделов нет: простаивает" : "владеет разделами " + numbers(assigned));
        }

        private void sleep(long ms) {
            long until = System.currentTimeMillis() + ms;
            while (running && System.currentTimeMillis() < until) {
                try {
                    Thread.sleep(Math.max(1, Math.min(50, until - System.currentTimeMillis())));
                } catch (InterruptedException exception) {
                    running = false;
                }
            }
            if (dead) throw new Died();
        }

        private void await(java.util.concurrent.Future<?> future) {
            try {
                future.get();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new KafkaException(exception);
            } catch (java.util.concurrent.ExecutionException exception) {
                throw exception.getCause() instanceof RuntimeException cause ? cause : new KafkaException(exception);
            }
        }
    }

    private static int attempt(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader(ATTEMPT_HEADER);
        return header == null ? 1 : Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8));
    }

    private static TopicPartition tp(ConsumerRecord<?, ?> record) {
        return new TopicPartition(record.topic(), record.partition());
    }

    private String place(TopicPartition tp, long offset) {
        return session.logical(tp.topic()) + "/P" + tp.partition() + "@" + offset;
    }

    private static String key(String key) {
        return key == null ? "без ключа" : key;
    }

    private String numbers(Collection<TopicPartition> partitions) {
        Set<String> names = new TreeSet<>();
        partitions.forEach(tp -> names.add(session.logical(tp.topic()) + "/P" + tp.partition()));
        return String.join(", ", names);
    }

    private static String brief(Throwable exception) {
        return exception.getClass().getSimpleName() + (exception.getMessage() == null ? "" : ": " + exception.getMessage());
    }

    private static void quietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException ignored) {
            // The client is going away; a failed goodbye changes nothing for the lab.
        }
    }
}
