package dev.lume;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput.DataOutput;
import org.apache.flink.streaming.runtime.watermarkstatus.StatusWatermarkValve;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;

/** Executes the fixed runtime valve directly, without a Lume implementation. */
public final class GateReference {
    public static void main(String[] args) throws Exception {
        String version = EnvironmentInformation.getVersion();
        if (!version.equals("2.0.0")) throw new IllegalStateException(version);
        ObjectMapper mapper = new ObjectMapper();
        List<Map<String,Object>> results = new ArrayList<>();
        for (JsonNode trace : mapper.readTree(new File(args[0]))) {
            int channels = trace.get("channels").asInt();
            StatusWatermarkValve valve = new StatusWatermarkValve(channels);
            long[] watermark = {Long.MIN_VALUE};
            boolean[] outputIdle = {false};
            boolean[] idle = new boolean[channels];
            DataOutput<?> output = (DataOutput<?>) Proxy.newProxyInstance(
                DataOutput.class.getClassLoader(), new Class<?>[] {DataOutput.class},
                (proxy, method, values) -> {
                    if (method.getName().equals("emitWatermark")) watermark[0] = ((Watermark) values[0]).getTimestamp();
                    if (method.getName().equals("emitWatermarkStatus")) outputIdle[0] = ((WatermarkStatus) values[0]).isIdle();
                    return null;
                });
            List<Map<String,Object>> outputs = new ArrayList<>();
            for (JsonNode event : trace.get("events")) {
                int channel = event.get("channel").asInt();
                if (event.get("kind").asText().equals("idle")) {
                    valve.inputWatermarkStatus(WatermarkStatus.IDLE, channel, output);
                    idle[channel] = true;
                } else {
                    if (idle[channel]) valve.inputWatermarkStatus(WatermarkStatus.ACTIVE, channel, output);
                    idle[channel] = false;
                    if (event.hasNonNull("watermark")) valve.inputWatermark(new Watermark(event.get("watermark").asLong()), channel, output);
                }
                Map<String,Object> state = new LinkedHashMap<>();
                state.put("watermark", watermark[0] == Long.MIN_VALUE ? null : watermark[0]);
                state.put("idle", outputIdle[0]);
                outputs.add(state);
            }
            results.add(Map.of("id", trace.get("id").asText(), "outputs", outputs));
        }
        mapper.writerWithDefaultPrettyPrinter().writeValue(new File(args[1]), Map.of("flink_version", version, "results", results));
    }
}
