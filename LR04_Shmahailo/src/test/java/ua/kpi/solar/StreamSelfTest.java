package ua.kpi.solar;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import java.nio.file.Files;
import java.time.Instant;
import java.util.List;

public final class StreamSelfTest {
    static final long BASE=1760000000000L;
    static String key="test|SOLAR_KV_001";
    static void require(boolean value,String desc) {
        if(!value) throw new AssertionError(desc);
    }
    static String event(long timestamp,int power,String event,double temp) {
        ObjectNode o=SolarStreams.JSON.createObjectNode();
        o.put("run_id","test");o.put("device_id","SOLAR_KV_001");o.put("event_id",event);
        o.put("event_ms",timestamp);o.put("power_w",power);o.put("temperature_c",temp);
        o.put("irradiance_w_m2",700);o.put("voltage_v",37);o.put("current_a",7);o.put("efficiency_pct",20);
        return o.toString();
    }
    static String marker(long timestamp) {
        return "{\"run_id\":\"test\",\"device_id\":\"__clock_0\",\"event_id\":\"clock\",\"event_ms\":"+timestamp+",\"marker\":true,\"power_w\":0}";
    }
    public static void run() throws Exception {
        var path=Files.createTempDirectory("lr04-streams-test");
        var props=SolarStreams.config("dummy:9092","lr04-test",path.toString(),"at_least_once");
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,1);
        try(var driver=new TopologyTestDriver(SolarStreams.topology(),props)) {
            var s=Serdes.String();
            var registry=driver.createInputTopic(SolarStreams.DEVICES,s.serializer(),s.serializer());
            var in=driver.createInputTopic(SolarStreams.INPUT,s.serializer(),s.serializer());
            var sessions=driver.createOutputTopic(SolarStreams.SESSIONS,s.deserializer(),s.deserializer());
            var alerts=driver.createOutputTopic(SolarStreams.ANOMALIES,s.deserializer(),s.deserializer());
            var invalid=driver.createOutputTopic(SolarStreams.INVALID,s.deserializer(),s.deserializer());
            registry.pipeInput("SOLAR_KV_001","{\"device_id\":\"SOLAR_KV_001\",\"rated_power_w\":450,\"region\":\"Kyiv\"}",Instant.ofEpochMilli(BASE));
            in.pipeInput(key,event(BASE,120,"e1",35),Instant.ofEpochMilli(BASE));
            in.pipeInput(key,event(BASE+30_000,240,"e2",91),Instant.ofEpochMilli(BASE+30_000));
            require(sessions.isEmpty(),"session must remain open");
            in.pipeInput(key,event(BASE+600_000,360,"e3",45),Instant.ofEpochMilli(BASE+600_000));
            in.pipeInput(key,event(BASE+630_000,-1,"bad",40),Instant.ofEpochMilli(BASE+630_000));
            in.pipeInput("test|__clock_0",marker(BASE+1_800_000),Instant.ofEpochMilli(BASE+1_800_000));
            List<KeyValue<String,String>> all=sessions.readKeyValuesToList();
            require(all.size()==2,"expected two final sessions, received "+all);
            ObjectNode a=SolarStreams.parse(all.get(0).value),b=SolarStreams.parse(all.get(1).value);
            if(a.path("start_ms").asLong()>b.path("start_ms").asLong()){ ObjectNode swap=a;a=b;b=swap; }
            require(a.path("event_count").asLong()==2,"first count");
            require(a.path("duration_seconds").asLong()==30,"duration");
            require(Math.abs(a.path("total_energy_wh").asDouble()-3.0)<1e-10,"energy");
            require(a.path("min_power_w").asInt()==120&&a.path("max_power_w").asInt()==240,"extrema");
            require(b.path("event_count").asLong()==1&&b.path("duration_seconds").asLong()==0,"second count");
            require(alerts.readKeyValuesToList().size()==1,"anomaly expected");
            require(invalid.readKeyValuesToList().size()==1,"invalid event expected");
            System.out.println("PASS: Kafka Streams topology, join, 2 sessions, aggregation, anomaly, invalid branch.");
        } finally {
            try(var files=Files.walk(path)) {
                for(var file:files.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(file);
            }
        }
        // EOS configuration check; live transactions require a broker.
        require("exactly_once_v2".equals(SolarStreams.config("dummy:9092","test","/tmp/state","exactly_once_v2")
                .getProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG)),"EOS configuration");
        System.out.println("PASS: exactly_once_v2 configuration.");
    }
    public static void main(String[] args) throws Exception { run(); }
}
