package nasa.pig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.LineRecordReader;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.pig.LoadFunc;
import org.apache.pig.backend.hadoop.executionengine.mapReduceLayer.PigSplit;
import org.apache.pig.data.Tuple;
import org.apache.pig.data.TupleFactory;

/**
 * Loads unchanged raw log lines as one chararray each.
 * Only LF ends a record (a bare CR stays inside the line, exactly like the controller's batcher),
 * and bytes are decoded as ISO-8859-1 so every input byte maps to one character.
 */
public class LfLineLoader extends LoadFunc {
    private final TupleFactory tuples = TupleFactory.getInstance();
    private RecordReader<LongWritable, Text> reader;

    @Override
    public void setLocation(String location, Job job) throws IOException {
        FileInputFormat.setInputPaths(job, location);
    }

    @Override
    public InputFormat<LongWritable, Text> getInputFormat() {
        return new LfTextInputFormat();
    }

    @Override
    @SuppressWarnings({"rawtypes", "unchecked"})
    public void prepareToRead(RecordReader reader, PigSplit split) {
        this.reader = reader;
    }

    @Override
    public Tuple getNext() throws IOException {
        Text line;
        try {
            if (!reader.nextKeyValue()) {
                return null;
            }
            line = reader.getCurrentValue();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while reading raw log lines", error);
        }
        return tuples.newTuple(new String(line.getBytes(), 0, line.getLength(), StandardCharsets.ISO_8859_1));
    }

    /** Hadoop text input whose only record delimiter is the LF byte. */
    public static class LfTextInputFormat extends TextInputFormat {
        @Override
        public RecordReader<LongWritable, Text> createRecordReader(InputSplit split, TaskAttemptContext context) {
            return new LineRecordReader(new byte[] {'\n'});
        }
    }
}
