import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Reads the three topics as Connect sink tasks would: once with one task for all tables, and at the
 * same time with one task per table. A task can only cut between two polls, so every poll is printed.
 */
public class Cuts {
  static final Pattern TX = Pattern.compile("\"txId\":(\\d+)");

  static void task(String name, List<String> tables, long end, PrintStream to) {
    Properties p = new Properties();
    p.put("bootstrap.servers", "kafka:9092");
    p.put("group.id", name + System.nanoTime());
    p.put("auto.offset.reset", "latest");
    p.put("key.deserializer", StringDeserializer.class.getName());
    p.put("value.deserializer", StringDeserializer.class.getName());
    try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
      c.subscribe(tables.stream().map(t -> "bank.public." + t).toList());
      for (long poll = 0; System.currentTimeMillis() < end; poll++) {
        ConsumerRecords<String, String> got = c.poll(Duration.ofMillis(500));
        String head = name + ',' + poll + ',' + System.currentTimeMillis() + ',';
        StringBuilder out = new StringBuilder(head).append("0,-,0\n");
        for (ConsumerRecord<String, String> r : got) {
          Matcher m = TX.matcher(r.value() == null ? "" : r.value());
          if (m.find()) {
            out.append(head).append(r.timestamp()).append(',').append(r.topic().substring(12))
               .append(',').append(m.group(1)).append('\n');
          }
        }
        to.print(out);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    long end = System.currentTimeMillis() + Long.parseLong(args[0]) * 1000;
    List<String> all = List.of("wallets", "merchants", "payments");
    PrintStream to = new PrintStream(System.out, true);
    List<Thread> tasks = new java.util.ArrayList<>();
    tasks.add(new Thread(() -> task("all", all, end, to)));
    for (String t : all) tasks.add(new Thread(() -> task(t, List.of(t), end, to)));
    for (Thread t : tasks) t.start();
    for (Thread t : tasks) t.join();
  }
}
