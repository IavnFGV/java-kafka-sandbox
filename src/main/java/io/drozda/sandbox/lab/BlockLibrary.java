package io.drozda.sandbox.lab;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

/** Every move the constructor can make. Missing a move for a new lab? Add one block here. */
@Component
public class BlockLibrary {

    public record Param(String name, String kind, boolean required, String about) {
    }

    public record Block(String name, String family, String title, String about, List<Param> params, Body body) {
        void run(LabSession session, Args args) throws Exception {
            body.run(session, args);
        }
    }

    interface Body {
        void run(LabSession session, Args args) throws Exception;
    }

    private final Map<String, Block> blocks = new LinkedHashMap<>();

    public BlockLibrary() {
        add("send", "Продюсер", "Отправить события",
                "Строка «ключ ТИП сумма флаги»: poison (не обработать никогда), flaky=2 (упадёт дважды). Дефис вместо ключа: без ключа.",
                List.of(producer(), topic(true), param("events", "list", true, "строки событий"),
                        param("partition", "number", false, "записать в конкретный раздел"),
                        param("repeat", "number", false, "повторить список событий N раз"),
                        param("sync", "flag", false, "ждать подтверждения каждого (по умолчанию да)"),
                        param("payload", "map", false, "дополнительные поля события"),
                        param("raw", "text", false, "записать вместо JSON этот текст"),
                        param("sameId", "text", false, "отправить с этим id: повтор на уровне приложения")), this::send);
        add("tombstone", "Продюсер", "Отправить tombstone", "Запись с ключом и пустым значением: просьба удалить ключ при compaction.",
                List.of(producer(), topic(true), param("key", "text", true, "ключ")), this::tombstone);
        add("producer.config", "Продюсер", "Перенастроить продюсера", "Меняет настоящие настройки KafkaProducer и пересоздаёт его.",
                List.of(producer(), param("config", "map", true, "acks, enable.idempotence, linger.ms, compression.type...")),
                (session, args) -> {
                    session.producer(args.text("producer")).reconfigure(args.map("config"));
                    session.fact("CONFIG", args.text("producer"), "новые настройки: " + args.map("config"));
                });
        add("tx.send", "Транзакции", "Отправить в транзакции", "Продюсеру нужен transactional.id. end: commit, abort или open (оставить открытой).",
                List.of(producer(), param("topics", "list", true, "топики: каждое событие попадёт в каждый"),
                        param("events", "list", true, "строки событий"), param("end", "text", true, "commit | abort | open")), this::transaction);
        add("tx.finish", "Транзакции", "Завершить открытую транзакцию", "Закрывает транзакцию, начатую с end: open.",
                List.of(producer(), param("end", "text", true, "commit | abort")), (session, args) -> finish(session, args.text("producer"), args.text("end")));
        add("consumer.start", "Консьюмер", "Запустить консьюмера", "Новый экземпляр приложения входит в свою группу.",
                List.of(consumer()), (session, args) -> each(session, args, LabConsumer::start));
        add("consumer.stop", "Консьюмер", "Остановить штатно", "Консьюмер закрывается и сразу выходит из группы.",
                List.of(consumer()), (session, args) -> each(session, args, LabConsumer::stop));
        add("consumer.crash", "Консьюмер", "Убить процесс", "Связь обрывается без прощания. Группа узнает об этом по session.timeout.ms.",
                List.of(consumer()), (session, args) -> each(session, args, LabConsumer::crash));
        add("consumer.crashAt", "Консьюмер", "Убить в точный момент",
                "Заряжает сбой. at: before-processing, after-processing (работа сделана, commit ещё нет), after-commit, inside-transaction, between-steps (между работой и commit, в любом их порядке).",
                List.of(consumer(), param("at", "text", true, "момент"), param("record", "number", false, "на какой по счёту записи")),
                (session, args) -> {
                    session.consumer(args.text("consumer")).armCrash(args.text("at"), args.number("record", 1));
                    session.fact("ARMED", args.text("consumer"), "будет убит на записи №" + args.number("record", 1) + ", момент: " + moment(args.text("at")), "warn");
                });
        add("consumer.pause", "Консьюмер", "Поставить чтение на паузу", "pause()/resume(): участник остаётся в группе, но не берёт записи.",
                List.of(consumer(), param("on", "flag", true, "true: пауза, false: продолжить")),
                (session, args) -> session.consumer(args.text("consumer")).pause(args.flag("on", true)));
        add("consumer.config", "Консьюмер", "Перенастроить консьюмера",
                "config: настройки Kafka. behavior: commit (before, after, auto, none), processingMs, slowKeys, writesDb, unique, attempts (0: бесконечно), "
                        + "backoffMs, backoffMultiplier, classify, giveUp (stop, skip, dlt, retry), dlt, retryTopic, delayMs, emit, transactional, require, known, deserializer.",
                List.of(consumer(), param("config", "map", false, "настройки KafkaConsumer"), param("behavior", "map", false, "правила обработки")),
                (session, args) -> {
                    session.consumer(args.text("consumer")).reconfigure(args.map("config"), args.map("behavior"));
                    Map<String, Object> changes = new LinkedHashMap<>(args.map("behavior"));
                    changes.putAll(args.map("config"));
                    session.fact("CONFIG", args.text("consumer"), "новые настройки: " + changes);
                });
        add("offsets.reset", "Offset", "Переставить закладку группы", "Меняет committed offset группы. Kafka откажет, если в группе есть живые участники.",
                List.of(param("group", "group", true, "группа"), topic(true), param("to", "text", true, "earliest | latest | номер"),
                        param("partition", "number", false, "только этот раздел")), this::resetOffsets);
        add("topic.partitions", "Топик", "Увеличить число разделов", "Уменьшить потом нельзя, старые записи не переезжают.",
                List.of(topic(true), param("total", "number", true, "сколько станет всего")), (session, args) -> {
                    session.admin.createPartitions(Map.of(session.physical(args.text("topic")), NewPartitions.increaseTo(args.number("total", 1)))).all().get();
                    session.fact("TOPIC", args.text("topic"), "теперь разделов: " + args.number("total", 1));
                    session.pause(2500);
                });
        add("topic.trim", "Топик", "Удалить старые записи", "Сдвигает начало раздела, как это делает retention.",
                List.of(topic(true), param("before", "number", true, "удалить записи до этого offset")), this::trim);
        add("topic.compact", "Топик", "Дождаться compaction", "Закрывает активный сегмент служебной записью и ждёт работу log cleaner (до 40 секунд). Топику нужен cleanup.policy=compact.",
                List.of(producer(), topic(true)), this::compact);
        add("network", "Сбои", "Испортить связь клиента", "mode: down, up, lose-ack (запись есть, подтверждения нет), lose-request (запись не дошла), slow.",
                List.of(param("client", "client", true, "продюсер или консьюмер"), param("mode", "text", true, "режим"),
                        param("count", "number", false, "сколько подтверждений потерять"), param("ms", "number", false, "задержка")), this::network);
        add("db", "База", "Включить или выключить базу", "Внешняя система рядом с Kafka.",
                List.of(param("available", "flag", true, "доступна ли")), (session, args) -> {
                    session.database().available(args.flag("available", true));
                    session.fact("DB", "база", args.flag("available", true) ? "снова доступна" : "недоступна", args.flag("available", true) ? "good" : "bad");
                });
        add("db.order", "База", "Сохранить заказ и сообщить о нём", "first: db, kafka или outbox. crash: сервис падает между двумя записями.",
                List.of(producer(), topic(true), param("events", "list", true, "строки событий"), param("first", "text", true, "порядок записи"),
                        param("crash", "flag", false, "упасть посередине")), this::saveOrder);
        add("outbox.relay", "База", "Запустить перекладчик outbox", "Читает неотправленные строки, публикует, отмечает. crash: падает после отправки, но до отметки.",
                List.of(producer(), topic(true), param("crash", "flag", false, "упасть до отметки")), this::relay);
        add("service.call", "Без Kafka", "Вызвать сервисы напрямую", "Отправитель по HTTP зовёт сервисы по очереди и ждёт каждый. Один не ответил за 2 секунды: заказ не принят, следующие о нём не узнают.",
                List.of(producer(), param("services", "service", true, "кого звать, по порядку"), param("events", "list", true, "строки событий")), this::callServices);
        add("service.hang", "Без Kafka", "Подвесить сервис", "Сервис принимает запрос и молчит.",
                List.of(param("service", "service", true, "сервис"), param("on", "flag", true, "true: завис, false: снова отвечает")), (session, args) -> {
                    DirectService service = session.service(args.text("service"));
                    service.hang(args.flag("on", true));
                    session.fact("SERVICE", service.def.id(), service.hung() ? "завис: запросы принимает, но не отвечает" : "снова отвечает", service.hung() ? "bad" : "good");
                });
        add("wait", "Время", "Подождать", "Ничего не делает заданное время.", List.of(param("ms", "number", true, "мс")),
                (session, args) -> session.pause(args.number("ms", 0)));
    }

    public Collection<Block> all() {
        return blocks.values();
    }

    public Block block(String name) {
        Block block = blocks.get(name);
        if (block == null) throw new IllegalArgumentException("Нет блока «" + name + "»");
        return block;
    }

    public boolean has(String name) {
        return blocks.containsKey(name);
    }

    private void add(String name, String family, String title, String about, List<Param> params, Body body) {
        blocks.put(name, new Block(name, family, title, about, params, body));
    }

    private static Param param(String name, String kind, boolean required, String about) {
        return new Param(name, kind, required, about);
    }

    private static Param producer() {
        return param("producer", "producer", true, "кто отправляет");
    }

    private static Param consumer() {
        return param("consumer", "consumer", true, "какой консьюмер");
    }

    private static Param topic(boolean required) {
        return param("topic", "topic", required, "топик");
    }

    private static void each(LabSession session, Args args, java.util.function.Consumer<LabConsumer> move) {
        args.list("consumer").forEach(name -> move.accept(session.consumer(name)));
    }

    private static String moment(String at) {
        return switch (at) {
            case "before-processing" -> "до обработки";
            case "after-processing" -> "работа сделана, commit ещё не отправлен";
            case "after-commit" -> "сразу после commit";
            case "inside-transaction" -> "внутри транзакции";
            case "between-steps" -> "между обработкой и commit";
            default -> throw new IllegalArgumentException("Неизвестный момент: " + at);
        };
    }

    private void send(LabSession session, Args args) {
        LabProducer producer = session.producer(args.text("producer"));
        String topic = args.text("topic");
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < args.number("repeat", 1); i++) lines.addAll(args.list("events"));
        boolean verbose = lines.size() <= 20;
        List<LabEvent> events = new ArrayList<>();
        List<Future<RecordMetadata>> pending = new ArrayList<>();
        long batchStarted = System.nanoTime();
        int failures = 0;
        for (String line : lines) {
            LabEvent event = session.nextEvent(line, args.map("payload"));
            if (args.has("sameId")) {
                event = new LabEvent(args.text("sameId"), event.key(), event.seq(), event.type(), event.amount(), event.poison(), event.flaky(), event.payload());
            }
            Integer partition = args.has("partition") ? args.number("partition", 0) : null;
            ProducerRecord<String, String> record = new ProducerRecord<>(session.physical(topic), partition, event.key(),
                    args.has("raw") ? args.text("raw") : event.toJson());
            long started = System.nanoTime();
            Future<RecordMetadata> result = submit(producer, record);
            if (args.flag("sync", true)) failures += confirm(session, producer, topic, event, result, started, verbose) ? 0 : 1;
            else {
                events.add(event);
                pending.add(result);
            }
        }
        if (!pending.isEmpty()) producer.client().flush();
        for (int i = 0; i < pending.size(); i++) {
            failures += confirm(session, producer, topic, events.get(i), pending.get(i), batchStarted, verbose) ? 0 : 1;
        }
        if (!verbose) {
            session.fact("SENT", producer.def.id(), "отправлено " + lines.size() + ", ошибок " + failures + ", за "
                    + (System.nanoTime() - batchStarted) / 1_000_000 + " мс", failures == 0 ? "good" : "bad");
        }
    }

    private static Future<RecordMetadata> submit(LabProducer producer, ProducerRecord<String, String> record) {
        try {
            return producer.client().send(record);
        } catch (RuntimeException exception) {
            return java.util.concurrent.CompletableFuture.failedFuture(exception);
        }
    }

    private static boolean confirm(LabSession session, LabProducer producer, String topic, LabEvent event,
            Future<RecordMetadata> result, long started, boolean verbose) {
        try {
            RecordMetadata metadata = result.get();
            long ms = (System.nanoTime() - started) / 1_000_000;
            session.recordSent(new LabSession.Sent(topic, event.id(), true, ms));
            if (verbose) {
                session.fact("SENT", producer.def.id(), metadata.hasOffset()
                        ? "отправил " + event.type() + " · " + (event.key() == null ? "без ключа" : event.key()) + " → "
                                + topic + "/P" + metadata.partition() + "@" + metadata.offset() + " за " + ms + " мс"
                        : "отправил " + event.type() + " и не стал ждать ответа (acks=0)");
            }
            return true;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException exception) {
            if (verbose) session.fact("SEND_FAILED", producer.def.id(), "отправка " + event.type() + " не подтверждена: " + LabSession.explain(exception), "bad");
        }
        session.recordSent(new LabSession.Sent(topic, event.id(), false, (System.nanoTime() - started) / 1_000_000));
        return false;
    }

    private void callServices(LabSession session, Args args) throws InterruptedException {
        String caller = args.text("producer");
        for (String line : args.list("events")) {
            LabEvent order = session.nextEvent(line, Map.of());
            boolean accepted = true;
            for (String name : args.list("services")) {
                DirectService service = session.service(name);
                long started = System.nanoTime();
                try {
                    service.call(order.key());
                    session.fact("CALLED", name, "получил " + order.key(), "good");
                } catch (java.io.IOException exception) {
                    session.fact("CALL_FAILED", caller, "ждал ответа «" + service.def.title() + "» " + (System.nanoTime() - started) / 1_000_000
                            + " мс и не дождался", "bad");
                    accepted = false;
                    break;
                }
            }
            session.fact(accepted ? "ORDER_OK" : "ORDER_LOST", caller, accepted ? order.key() + ": клиент видит «Заказ принят»"
                    : order.key() + ": клиент видит ошибку, заказ потерян", accepted ? "good" : "bad");
        }
    }

    private void tombstone(LabSession session, Args args) throws Exception {
        RecordMetadata metadata = session.producer(args.text("producer")).client()
                .send(new ProducerRecord<>(session.physical(args.text("topic")), args.text("key"), null)).get();
        session.fact("SENT", args.text("producer"), "отправил tombstone для " + args.text("key") + " → P" + metadata.partition() + "@" + metadata.offset());
    }

    private void transaction(LabSession session, Args args) throws Exception {
        LabProducer owner = session.producer(args.text("producer"));
        KafkaProducer<String, String> client = owner.client();
        client.beginTransaction();
        session.fact("TX", owner.def.id(), "транзакция открыта");
        for (String line : args.list("events")) {
            LabEvent event = session.nextEvent(line, Map.of());
            for (String topic : args.list("topics")) {
                client.send(new ProducerRecord<>(session.physical(topic), event.key(), event.toJson())).get();
                session.fact("SENT", owner.def.id(), "записал " + event.type() + " · " + event.key() + " в " + topic + ", пока не закоммичено");
            }
        }
        if (!args.text("end").equals("open")) finish(session, owner.def.id(), args.text("end"));
    }

    private static void finish(LabSession session, String producer, String end) {
        KafkaProducer<String, String> client = session.producer(producer).client();
        if (end.equals("commit")) client.commitTransaction();
        else if (end.equals("abort")) client.abortTransaction();
        else throw new IllegalArgumentException("Транзакцию можно закрыть только commit или abort");
        session.fact("TX", producer, end.equals("commit") ? "транзакция закоммичена" : "транзакция отменена", end.equals("commit") ? "good" : "warn");
    }

    private void resetOffsets(LabSession session, Args args) throws Exception {
        String topic = session.physical(args.text("topic"));
        List<TopicPartition> partitions = session.ends().keySet().stream().filter(tp -> tp.topic().equals(topic))
                .filter(tp -> !args.has("partition") || tp.partition() == args.number("partition", 0)).toList();
        Map<TopicPartition, OffsetAndMetadata> target = new LinkedHashMap<>();
        for (TopicPartition tp : partitions) {
            long offset = switch (args.text("to")) {
                case "earliest" -> offset(session, tp, OffsetSpec.earliest());
                case "latest" -> offset(session, tp, OffsetSpec.latest());
                default -> args.number("to", 0);
            };
            target.put(tp, new OffsetAndMetadata(offset));
        }
        session.admin.alterConsumerGroupOffsets(session.scoped(args.text("group")), target).all().get();
        session.fact("OFFSETS", args.text("group"), "закладка переставлена: " + args.text("to"));
    }

    private static long offset(LabSession session, TopicPartition tp, OffsetSpec spec) throws Exception {
        ListOffsetsResult.ListOffsetsResultInfo info = session.admin.listOffsets(Map.of(tp, spec)).partitionResult(tp).get();
        return info.offset();
    }

    private void trim(LabSession session, Args args) throws Exception {
        String topic = session.physical(args.text("topic"));
        session.refresh();
        Map<TopicPartition, RecordsToDelete> request = new LinkedHashMap<>();
        session.ends().forEach((tp, end) -> {
            if (tp.topic().equals(topic)) request.put(tp, RecordsToDelete.beforeOffset(Math.min(end, args.number("before", 0))));
        });
        session.admin.deleteRecords(request).all().get();
        session.fact("TOPIC", args.text("topic"), "записи до offset " + args.number("before", 0) + " удалены", "warn");
    }

    private void compact(LabSession session, Args args) throws Exception {
        String topic = args.text("topic");
        session.refresh();
        int before = session.stored(topic).size();
        session.pause(300);
        for (TopicPartition tp : session.ends().keySet()) {
            if (!session.logical(tp.topic()).equals(topic)) continue;
            LabEvent marker = session.nextEvent("служебная СЕГМЕНТ", Map.of());
            session.producer(args.text("producer")).client()
                    .send(new ProducerRecord<>(tp.topic(), tp.partition(), marker.key(), marker.toJson())).get();
        }
        session.fact("TOPIC", topic, "активный сегмент закрыт служебной записью, ждём log cleaner");
        long deadline = System.currentTimeMillis() + 40_000;
        while (System.currentTimeMillis() < deadline) {
            session.pause(1000);
            session.refresh();
            if (session.stored(topic).size() <= before) {
                session.fact("TOPIC", topic, "compaction прошла: записей было " + before + ", осталось " + session.stored(topic).size(), "good");
                return;
            }
        }
        session.fact("TOPIC", topic, "log cleaner ещё не добрался до топика", "warn");
    }

    private void network(LabSession session, Args args) {
        String client = args.text("client");
        NetworkLink link = session.producers().containsKey(client) ? session.producer(client).link : session.consumer(client).link();
        if (link == null) throw new IllegalStateException("«" + client + "» не запущен");
        String text = switch (args.text("mode")) {
            case "down" -> { link.down(true); yield "связь оборвана"; }
            case "up" -> { link.down(false); link.latency(0); link.loseAcks(0); link.loseRequests(0); yield "связь восстановлена"; }
            case "lose-ack" -> { link.loseAcks(args.number("count", 1)); yield "следующих подтверждений потеряется: " + args.number("count", 1); }
            case "lose-request" -> { link.loseRequests(args.number("count", 1)); yield "следующих отправок не дойдёт: " + args.number("count", 1); }
            case "slow" -> { link.latency(args.number("ms", 300)); yield "задержка каждого запроса " + args.number("ms", 300) + " мс"; }
            default -> throw new IllegalArgumentException("Неизвестный режим сети: " + args.text("mode"));
        };
        session.fact("NETWORK", client, text, args.text("mode").equals("up") ? "good" : "warn");
    }

    private void saveOrder(LabSession session, Args args) {
        LabProducer producer = session.producer(args.text("producer"));
        String topic = args.text("topic");
        for (String line : args.list("events")) {
            LabEvent event = session.nextEvent(line, Map.of());
            boolean crash = args.flag("crash", false);
            String first = args.text("first");
            Runnable toDatabase = () -> {
                session.database().saveOrder(event, first.equals("outbox"));
                session.fact("DB", "база", "заказ " + event.key() + " сохранён" + (first.equals("outbox") ? " вместе со строкой outbox" : ""), "good");
            };
            Runnable toKafka = () -> confirm(session, producer, topic, event,
                    submit(producer, new ProducerRecord<>(session.physical(topic), event.key(), event.toJson())), System.nanoTime(), true);
            (first.equals("kafka") ? toKafka : toDatabase).run();
            if (crash) {
                session.fact("CRASHED", producer.def.id(), "сервис упал между двумя шагами", "bad");
                return;
            }
            if (first.equals("db")) toKafka.run();
            else if (first.equals("kafka")) toDatabase.run();
        }
    }

    private void relay(LabSession session, Args args) {
        LabProducer producer = session.producer(args.text("producer"));
        String topic = args.text("topic");
        for (LabEvent event : session.database().unsent()) {
            boolean stored = confirm(session, producer, topic, event,
                    submit(producer, new ProducerRecord<>(session.physical(topic), event.key(), event.toJson())), System.nanoTime(), true);
            if (!stored) return;
            if (args.flag("crash", false)) {
                session.fact("CRASHED", "outbox", "перекладчик упал: событие отправлено, но не отмечено", "bad");
                return;
            }
            session.database().markSent(event.id());
        }
        session.fact("DB", "outbox", "неотправленных строк: " + session.database().unsent().size(), "good");
    }

}
