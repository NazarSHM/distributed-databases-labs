package ua.kpi.solar;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.ArrayList;
public class FullReplay {
 public static void main(String[] args) throws Exception {
  Path p=Path.of(args[0]);
  var props=SolarStreams.config("dummy:9092","lr04-full-test",Files.createTempDirectory("full-replay").toString(),"at_least_once");
  props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,1);
  try(var driver=new TopologyTestDriver(SolarStreams.topology(),props)) {
   var s=Serdes.String();
   var registry=driver.createInputTopic(SolarStreams.DEVICES,s.serializer(),s.serializer());
   var in=driver.createInputTopic(SolarStreams.INPUT,s.serializer(),s.serializer());
   var sessions=driver.createOutputTopic(SolarStreams.SESSIONS,s.deserializer(),s.deserializer());
   var anomaly=driver.createOutputTopic(SolarStreams.ANOMALIES,s.deserializer(),s.deserializer());
   var invalid=driver.createOutputTopic(SolarStreams.INVALID,s.deserializer(),s.deserializer());
   for(String raw:Files.readAllLines(p.resolve("registry.jsonl"))) registry.pipeInput(SolarStreams.parse(raw).get("device_id").asText(),raw);
   for(String raw:Files.readAllLines(p.resolve("events.jsonl"))) {
    var e=SolarStreams.parse(raw); in.pipeInput(e.get("run_id").asText()+"|"+e.get("device_id").asText(),raw,Instant.ofEpochMilli(e.get("event_ms").asLong()));
   }
   long t=1760001800000L;
   in.pipeInput("offline-test|__clock_0","{\"run_id\":\"offline-test\",\"device_id\":\"__clock_0\",\"event_id\":\"clock\",\"event_ms\":"+t+",\"marker\":true,\"power_w\":0}",Instant.ofEpochMilli(t));
   var summaries=sessions.readKeyValuesToList();var alerts=anomaly.readKeyValuesToList();
   Files.write(p.resolve("actual_sessions.jsonl"),summaries.stream().map(kv->kv.value).toList());
   Files.write(p.resolve("actual_anomalies.txt"),alerts.stream().map(kv->kv.key).toList());
   if(!invalid.isEmpty()) throw new AssertionError("Unexpected invalid records");
   System.out.println("Offline replay: "+summaries.size()+" sessions, "+alerts.size()+" anomalies");
  }
 }
}
