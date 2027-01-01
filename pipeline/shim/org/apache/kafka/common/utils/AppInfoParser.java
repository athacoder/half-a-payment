package org.apache.kafka.common.utils;

/** Iceberg 1.12.0 is built for Kafka 3.9 and looks here. Kafka 4.4 moved the class to `internals`. */
public class AppInfoParser {
  public static String getVersion() {
    return org.apache.kafka.common.utils.internals.AppInfoParser.getVersion();
  }

  public static String getCommitId() {
    return org.apache.kafka.common.utils.internals.AppInfoParser.getCommitId();
  }
}
