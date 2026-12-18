package ua.kpi.solar;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.KeyValueStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public final class SolarStreams {
    static final ObjectMapper JSON = new ObjectMapper();
    static final String INPUT = "solar-input-shmahailo-lr04";
    static final String DEVICES = "solar-devices-shmahailo-lr04";
    static final String SESSIONS = "solar-sessions-shmahailo-lr04";
    static final String ANOMALIES = "solar-anomalies-shmahailo-lr04";
    static final String INVALID = "solar-invalid-shmahailo-lr04";
    static final long GAP_MS = 300_000;
    static final long GRACE_MS = 60_000;
    static final int PERIOD_SECONDS = 30;

    private SolarStreams() {}

    static ObjectNode parse(String v) {
        try {
            JsonNode n = JSON.readTree(v);
            if (n instanceof ObjectNode o) return o;
        } catch (Exception ignored) {}
        ObjectNode o = JSON.createObjectNode();
        o.put("error", "malformed_json");
        return o;
    }
    static String field(ObjectNode n, String k) { return n.path(k).asText(""); }

    static String invalid(ObjectNode n, String key) {
        if (n.has("error")) return n.path("error").asText();
        if (field(n, "run_id").isBlank() || field(n, "device_id").isBlank()
                || field(n, "event_id").isBlank() || !n.path("event_ms").isIntegralNumber()
                || n.path("event_ms").asLong() <= 0) return "missing_fields";
        if (!key.equals(field(n,"run_id")+"|"+field(n,"device_id"))) return "key_mismatch";
        if (n.path("marker").asBoolean()) return null;
        if (!n.path("power_w").isIntegralNumber() || n.path("power_w").asInt() < 0
                || n.path("power_w").asInt() > 2000) return "invalid_power";
        for (String f : new String[]{"voltage_v","current_a","temperature_c","efficiency_pct","irradiance_w_m2"}) {
            if (!n.path(f).isNumber() || !Double.isFinite(n.path(f).asDouble())) return "invalid_"+f;
        }
        if (n.path("irradiance_w_m2").asDouble() < 0 || n.path("irradiance_w_m2").asDouble() > 1400
                || n.path("efficiency_pct").asDouble() < 0 || n.path("efficiency_pct").asDouble() > 40
                || n.path("temperature_c").asDouble() < -60 || n.path("temperature_c").asDouble() > 150
                || n.path("voltage_v").asDouble() < 0 || n.path("current_a").asDouble() < 0)
            return "invalid_range";
        return null;
    }
    static String validate(String key, String raw) {
        ObjectNode n=parse(raw);
        String error=invalid(n,key);
        if (error!=null) n.put("error",error);
        return n.toString();
    }
    static String enrich(String raw, String metadata) {
        ObjectNode event = parse(raw);
        if (event.path("marker").asBoolean()) return event.toString();
        ObjectNode panel = parse(metadata);
        if (!panel.path("rated_power_w").isIntegralNumber() || panel.path("rated_power_w").asInt()<=0
                || !field(panel,"device_id").equals(field(event,"device_id"))) {
            event.put("error", "missing_device_metadata");
        } else {
            event.put("rated_power_w", panel.path("rated_power_w").asInt());
            event.put("region", field(panel,"region"));
        }
        return event.toString();
    }
    static Iterable<KeyValue<String,String>> anomalies(String key, String raw) {
        ObjectNode e=parse(raw);
        java.util.List<KeyValue<String,String>> out=new java.util.ArrayList<>();
        if (e.path("marker").asBoolean()) return out;
        if (e.path("temperature_c").asDouble()>80) addAlert(out,key,e,"OVERHEAT");
        if (e.path("irradiance_w_m2").asDouble()>=500 && e.path("efficiency_pct").asDouble()<12)
            addAlert(out,key,e,"LOW_EFFICIENCY");
        if (e.path("power_w").asInt()>e.path("rated_power_w").asInt()*1.1)
            addAlert(out,key,e,"POWER_OVERRATING");
        return out;
    }
    static void addAlert(java.util.List<KeyValue<String,String>> out,String key,ObjectNode e,String rule) {
        ObjectNode copy=e.deepCopy(); copy.put("rule",rule);
        out.add(KeyValue.pair(key+"|"+field(e,"event_id")+"|"+rule,copy.toString()));
    }

    // O(1) aggregation state per session: exact watt-seconds, count, extrema.
    // Energy assumes each reading represents a 30-second sample interval.
    static String zero() {
        ObjectNode a=JSON.createObjectNode();
        a.put("count",0L); a.put("sum_w",0L); a.put("min_w",Integer.MAX_VALUE);
        a.put("max_w",Integer.MIN_VALUE);
        return a.toString();
    }
    static String add(String key,String raw,String aggregate) {
        ObjectNode a=parse(aggregate), e=parse(raw);
        int power=e.path("power_w").asInt(0);
        a.put("count",a.path("count").asLong()+1);
        a.put("sum_w",a.path("sum_w").asLong()+power);
        a.put("min_w",Math.min(a.path("min_w").asInt(),power));
        a.put("max_w",Math.max(a.path("max_w").asInt(),power));
        return a.toString();
    }
    static String merge(String key,String aRaw,String bRaw) {
        ObjectNode a=parse(aRaw),b=parse(bRaw);
        if(a.path("count").asLong()==0) return bRaw;
        if(b.path("count").asLong()==0) return aRaw;
        a.put("count",a.path("count").asLong()+b.path("count").asLong());
        a.put("sum_w",a.path("sum_w").asLong()+b.path("sum_w").asLong());
        a.put("min_w",Math.min(a.path("min_w").asInt(),b.path("min_w").asInt()));
        a.put("max_w",Math.max(a.path("max_w").asInt(),b.path("max_w").asInt()));
        return a.toString();
    }
    static KeyValue<String,String> session(Windowed<String> w,String raw) {
        ObjectNode a=parse(raw);
        String[] parts=w.key().split("\\|",2);
        long start=w.window().start(),end=w.window().end(),count=a.path("count").asLong();
        String id=w.key()+"|"+start+"|"+end;
        ObjectNode result=JSON.createObjectNode();
        result.put("run_id",parts[0]);result.put("device_id",parts[1]);result.put("session_id",id);
        result.put("start_ms",start);result.put("end_ms",end);
        result.put("duration_seconds",(end-start)/1000);
        result.put("event_count",count);
        result.put("total_energy_wh",a.path("sum_w").asLong()*PERIOD_SECONDS/3600.0);
        result.put("avg_power_w",a.path("sum_w").asLong()/(double)count);
        result.put("min_power_w",a.path("min_w").asInt());result.put("max_power_w",a.path("max_w").asInt());
        return KeyValue.pair(id,result.toString());
    }
    public static Topology topology() {
        StreamsBuilder builder=new StreamsBuilder();
        GlobalKTable<String,String> devices=builder.globalTable(DEVICES,Consumed.with(Serdes.String(),Serdes.String()),
                Materialized.<String,String,KeyValueStore<Bytes,byte[]>>as("panel-registry-shmahailo")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.String()));
        KStream<String,String> input=builder.stream(INPUT,Consumed.with(Serdes.String(),Serdes.String()))
                .filter((key,value)->key!=null&&value!=null).mapValues(SolarStreams::validate);
        input.filter((k,v)->parse(v).has("error")).to(INVALID,Produced.with(Serdes.String(),Serdes.String()));
        KStream<String,String> joined=input.filterNot((k,v)->parse(v).has("error"))
                .leftJoin(devices,(k,v)->field(parse(v),"device_id"),SolarStreams::enrich);
        joined.filter((k,v)->parse(v).has("error")).to(INVALID,Produced.with(Serdes.String(),Serdes.String()));
        KStream<String,String> valid=joined.filterNot((k,v)->parse(v).has("error"));
        valid.flatMap(SolarStreams::anomalies).to(ANOMALIES,Produced.with(Serdes.String(),Serdes.String()));
        KTable<Windowed<String>,String> active=valid.groupByKey(Grouped.with(Serdes.String(),Serdes.String()))
                .windowedBy(SessionWindows.ofInactivityGapAndGrace(Duration.ofMillis(GAP_MS),Duration.ofMillis(GRACE_MS)))
                .aggregate(SolarStreams::zero,SolarStreams::add,SolarStreams::merge,
                    Materialized.<String,String,SessionStore<Bytes,byte[]>>as("active-sessions-shmahailo")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.String()));
        active.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream().filter((w,v)->v!=null&&!w.key().contains("|__clock_"))
                .map(SolarStreams::session).to(SESSIONS,Produced.with(Serdes.String(),Serdes.String()));
        return builder.build();
    }
    static Properties config(String broker,String app,String state,String guarantee) {
        Properties p=new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG,app);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,broker);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,guarantee);
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,Serdes.StringSerde.class.getName());
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.StringSerde.class.getName());
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG,1);
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,2);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG,100);
        p.put("statestore.cache.max.bytes",0);
        p.put(StreamsConfig.STATE_DIR_CONFIG,state);
        p.put("consumer.auto.offset.reset","earliest");
        return p;
    }
    public static void main(String[] args) throws InterruptedException {
        String broker=System.getenv().getOrDefault("KAFKA_BOOTSTRAP","kafka:29092");
        String app=System.getenv().getOrDefault("STREAMS_APP_ID","solar-streams-shmahailo-lr04");
        String state=System.getenv().getOrDefault("STREAMS_STATE_DIR","/state");
        String guarantee=System.getenv().getOrDefault("STREAMS_GUARANTEE","exactly_once_v2");
        Topology topology=topology();
        System.out.println("Kafka Streams application: "+app+" | processing.guarantee="+guarantee+" | gap=5m | grace=1m");
        System.out.println(topology.describe());
        KafkaStreams streams=new KafkaStreams(topology,config(broker,app,state,guarantee));
        CountDownLatch shutdown=new CountDownLatch(1);
        streams.setStateListener((now,old)->System.out.println("STREAMS STATE "+old+" -> "+now+" "+Instant.now()));
        streams.setUncaughtExceptionHandler(error->{
            error.printStackTrace(); return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        Runtime.getRuntime().addShutdownHook(new Thread(()->{
            streams.close(Duration.ofSeconds(20));shutdown.countDown();
        }));
        streams.start();
        while(!shutdown.await(2,java.util.concurrent.TimeUnit.SECONDS)) {
            if(streams.state()==KafkaStreams.State.ERROR || streams.state()==KafkaStreams.State.NOT_RUNNING) {
                streams.close(Duration.ofSeconds(10)); System.exit(2);
            }
        }
    }
}
