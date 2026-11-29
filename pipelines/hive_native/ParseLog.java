package nasa;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.StringObjectInspector;

/** Return a typed struct, including a valid flag and malformed reason. */
public class ParseLog extends GenericUDF {
    private StringObjectInspector input;

    @Override
    public ObjectInspector initialize(ObjectInspector[] arguments) throws UDFArgumentException {
        if (arguments.length != 1 || !(arguments[0] instanceof StringObjectInspector))
            throw new UDFArgumentException("nasa_parse requires one raw STRING");
        input = (StringObjectInspector) arguments[0];
        List<String> names = Arrays.asList("valid", "reason", "host", "timestamp", "log_date", "log_hour",
            "http_method", "resource_path", "protocol_version", "status_code", "bytes_transferred");
        List<ObjectInspector> fields = new ArrayList<ObjectInspector>();
        for (int i=0; i<names.size(); i++) {
            if (i == 0) fields.add(PrimitiveObjectInspectorFactory.javaBooleanObjectInspector);
            else if (i == 5 || i == 9) fields.add(PrimitiveObjectInspectorFactory.javaIntObjectInspector);
            else if (i == 10) fields.add(PrimitiveObjectInspectorFactory.javaLongObjectInspector);
            else fields.add(PrimitiveObjectInspectorFactory.javaStringObjectInspector);
        }
        return ObjectInspectorFactory.getStandardStructObjectInspector(names, fields);
    }

    @Override
    public Object evaluate(DeferredObject[] arguments) throws HiveException {
        return NasaParser.parse(input.getPrimitiveJavaObject(arguments[0].get()));
    }

    @Override
    public String getDisplayString(String[] children) { return "nasa_parse(raw)"; }
}
