package dev.lume;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.util.CloseableIterator;

/** Fixed-release SQL oracle; never used to plan or execute a Lume job. */
public final class Reference {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("cases.json output.json");
        ObjectMapper mapper = new ObjectMapper();
        String version = EnvironmentInformation.getVersion();
        if (!version.equals("2.0.0")) throw new IllegalStateException("unexpected Flink version: "+version);
        JsonNode cases = mapper.readTree(new File(args[0]));
        List<Map<String,Object>> results = new ArrayList<>();
        for (String mode : List.of("streaming", "batch")) {
            Configuration configuration = new Configuration();
            configuration.setString("execution.runtime-mode", mode.toUpperCase());
            configuration.setString("parallelism.default", "1");
            configuration.setString("taskmanager.numberOfTaskSlots", "1");
            configuration.setString("taskmanager.memory.process.size", "512mb");
            configuration.setString("jobmanager.memory.process.size", "512mb");
            configuration.setString("rest.bind-port", "0");
            configuration.setString("jobmanager.bind-host", "127.0.0.1");
            configuration.setString("taskmanager.bind-host", "127.0.0.1");
            configuration.setString("table.local-time-zone", "UTC");
            TableEnvironment environment = TableEnvironment.create(EnvironmentSettings.newInstance().withConfiguration(configuration).build());
            for (JsonNode test : cases) {
                if (test.has("modes") && !test.get("modes").toString().contains("\""+mode+"\"")) continue;
                Map<String,Object> result = new LinkedHashMap<>();
                result.put("id", test.get("id").asText()); result.put("mode", mode);
                try {
                    if (test.has("setup")) {
                        for (JsonNode sql : test.get("setup")) environment.executeSql(sql.asText());
                    }
                    Table table = environment.sqlQuery(test.get("sql").asText());
                    List<Map<String,Object>> schema = new ArrayList<>();
                    for (int i=0; i<table.getResolvedSchema().getColumnCount(); i++) {
                        var logical = table.getResolvedSchema().getColumnDataTypes().get(i).getLogicalType();
                        schema.add(Map.of("name", table.getResolvedSchema().getColumnNames().get(i), "type", logical.copy(true).asSerializableString(), "nullable", logical.isNullable()));
                    }
                    result.put("schema", schema);
                    result.put("validated", true);
                    if (test.path("execute").asBoolean(true)) {
                        List<Map<String,Object>> rows = new ArrayList<>();
                        try (CloseableIterator<Row> iterator = table.execute().collect()) {
                            while (iterator.hasNext()) {
                                Row row = iterator.next();
                                List<String> values = new ArrayList<>();
                                for (int i=0; i<row.getArity(); i++) {
                                    Object value = row.getField(i);
                                    values.add(value==null ? null : value instanceof BigDecimal ? ((BigDecimal)value).toPlainString() : value.toString());
                                }
                                rows.add(Map.of("kind",row.getKind().shortString(),"values",values));
                            }
                        }
                        result.put("rows", rows);
                    }
                    result.put("accepted",true);
                } catch (Exception error) {
                    result.put("accepted",false);
                    result.put("error",error.toString());
                    List<String> causes = new ArrayList<>();
                    for (Throwable cause = error.getCause(); cause != null && causes.size() < 16; cause = cause.getCause()) causes.add(cause.toString());
                    result.put("causes", causes);
                }
                results.add(result);
                mapper.writerWithDefaultPrettyPrinter().writeValue(new File(args[1]),Map.of("flink_version",version,"results",results));
            }
        }
    }
}
