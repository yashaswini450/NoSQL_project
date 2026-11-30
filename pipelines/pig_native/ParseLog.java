package nasa.pig;

import java.io.IOException;
import java.util.Arrays;
import nasa.NasaParser;
import org.apache.pig.EvalFunc;
import org.apache.pig.data.DataType;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;
import org.apache.pig.impl.logicalLayer.schema.Schema;

/**
 * Pig UDF: one raw log line -> one typed outcome tuple (valid flag, malformed reason, nine fields).
 * The parsing itself is the shared JVM port of the canonical nasa-log-v2 rules.
 */
public class ParseLog extends EvalFunc<Tuple> {
    private static final String[] NAMES = {"valid", "reason", "host", "request_time", "log_date", "log_hour",
        "http_method", "resource_path", "protocol_version", "status_code", "bytes_transferred"};
    private static final byte[] TYPES = {DataType.BOOLEAN, DataType.CHARARRAY, DataType.CHARARRAY,
        DataType.CHARARRAY, DataType.CHARARRAY, DataType.INTEGER, DataType.CHARARRAY, DataType.CHARARRAY,
        DataType.CHARARRAY, DataType.INTEGER, DataType.LONG};
    private final TupleFactory tuples = TupleFactory.getInstance();

    @Override
    public Tuple exec(Tuple input) throws IOException {
        if (input == null || input.size() != 1) {
            throw new IOException("ParseLog requires exactly one raw chararray line");
        }
        Object raw = input.get(0);
        if (raw != null && !(raw instanceof String)) {
            throw new IOException("ParseLog expects a chararray from LfLineLoader, got " + DataType.findTypeName(raw));
        }
        return tuples.newTuple(Arrays.asList(NasaParser.parse((String) raw)));
    }

    @Override
    public Schema outputSchema(Schema input) {
        Schema fields = new Schema();
        for (int i = 0; i < NAMES.length; i++) {
            fields.add(new Schema.FieldSchema(NAMES[i], TYPES[i]));
        }
        try {
            return new Schema(new Schema.FieldSchema("outcome", fields, DataType.TUPLE));
        } catch (Exception error) {
            throw new IllegalStateException("Cannot build the ParseLog output schema", error);
        }
    }
}
